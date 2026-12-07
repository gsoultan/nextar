// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gsoultan/nextar/pkg/gpool"
	"github.com/gsoultan/nextar/pkg/pooling"
)

// errClosing reports a client that finished authenticating after the proxy had
// begun to shut down.
var errClosing = errors.New("pgproxy: shutting down")

// Refusals of a replication client. They are distinct so the client can be told
// which, in SQLSTATE terms: asking for something this proxy is not configured to
// give, arriving when every place is taken, or the server not answering.
var (
	errReplicationDisabled    = errors.New("pgproxy: replication connections are not enabled")
	errReplicationFull        = errors.New("pgproxy: too many replication connections")
	errReplicationUnavailable = errors.New("pgproxy: server refused or did not answer a replication connection")
)

// cancelTimeout bounds the side connection a cancellation request opens.
const cancelTimeout = 5 * time.Second

// cancelKey identifies a session for cancellation. Every client is given a
// generated one rather than its backend's, because a client keeps its key for
// the whole session while the backend behind it changes every transaction.
type cancelKey struct {
	pid uint32
	// secret is a string rather than a []byte so the key stays comparable and can
	// be a map key. Protocol 3.2 made the server's own key variable length; the
	// four bytes issued here are what a 3.0 client's fixed-size CancelRequest
	// can carry.
	secret string
}

// Proxy accepts PostgreSQL clients and multiplexes them onto a pool of real
// server connections.
//
// This is the shape gpool cannot take as a library: bounding connections across
// separate applications needs a process that outlives all of them. What the
// library does provide is everything below the wire protocol — the pool here is
// the same pooling.Core every gpool vendor runs on.
type Proxy struct {
	config Config
	tls    *tls.Config

	// routing is the routes in force and users the client credentials. Both
	// are swapped whole by Reload, and read without a lock.
	routing atomic.Pointer[routing]
	users   atomic.Pointer[userlist]

	// lookup asks PostgreSQL for the credentials of a client the userlist does
	// not name. Nil without AuthLookup.
	lookup atomic.Pointer[lookup]

	// reloading serialises Reload. live is every pool not yet closed, routed
	// or retired, so that Close can find the ones a session still holds.
	reloading sync.Mutex
	live      map[*pool]struct{}

	// decoy authenticates nobody. It gives an unknown username the same work and
	// the same timing as a known one.
	decoy verifier

	listener net.Listener
	unix     net.Listener
	clients  chan struct{}

	// poller is the readiness source every worker waits on, and socks is how a
	// worker turns the descriptor number it reports back into a socket.
	poller  *poller
	socks   *sockTable
	workers sync.WaitGroup

	// started says the workers are running. starting serialises bringing them
	// up with Close, which may come while Serve is still doing it.
	starting sync.Mutex
	started  bool

	// reserve is how a parked worker is called in, parked counts the ones that
	// could be, and halt releases them all when the proxy stops.
	reserve chan struct{}
	parked  atomic.Int32
	halt    chan struct{}

	// inbox carries work onto a worker from a goroutine that is not one: a
	// handshake that finished with a query already in hand, a dial that
	// completed. wakeR and wakeW are the pipe that gets a worker's attention.
	// It is not on the path of a query.
	inboxMu     sync.Mutex
	inbox       []func(*worker)
	inboxClosed bool
	wakeR       int
	wakeW       int
	stopping    atomic.Bool

	// traffic is what every session has been answered, whichever pool it
	// was routed to: a pool a Reload retired takes its own counts with it,
	// and these must not go backwards when it does.
	traffic tally

	// replicating counts the dedicated connections held by replication clients,
	// which are outside the pool and so outside its accounting.
	replicating atomic.Int32

	mu       sync.Mutex
	sessions map[cancelKey]*session

	wg      sync.WaitGroup
	ctx     context.Context
	stop    context.CancelFunc
	closing atomic.Bool
}

// New prepares a proxy. Nothing is accepted until Serve is called.
func New(config Config) (*Proxy, error) {
	config = config.WithDefaults()
	if err := config.Validate(); err != nil {
		return nil, err
	}

	users, err := loadUserlist(config.Userlist)
	if err != nil {
		return nil, err
	}
	asker, err := newAuthLookup(config)
	if err != nil {
		return nil, err
	}
	decoy, err := deriveVerifier(randomSecret(), defaultSCRAMIterations)
	if err != nil {
		return nil, err
	}

	tlsConfig, err := clientTLS(config)
	if err != nil {
		return nil, err
	}

	ctx, stop := context.WithCancel(context.Background())
	p := &Proxy{
		config:   config,
		tls:      tlsConfig,
		live:     make(map[*pool]struct{}),
		decoy:    decoy,
		socks:    newSockTable(descriptorLimit()),
		clients:  make(chan struct{}, config.MaxClients),
		sessions: make(map[cancelKey]*session),
		ctx:      ctx,
		stop:     stop,
	}
	p.users.Store(&users)
	p.lookup.Store(asker)

	// Each upstream is parsed here, so that a bad connection string stops the
	// proxy from starting instead of failing every dial.
	table, _, err := p.route(config.routes(), nil)
	if err != nil {
		stop()
		return nil, err
	}
	p.routing.Store(table)
	return p, nil
}

// route builds the routing for routes, reusing a pool of current whose route is
// unchanged. It reports the pools of current it did not reuse, which the caller
// retires once the new routing is in force. On error nothing it opened is left.
func (p *Proxy) route(routes []Route, current *routing) (*routing, []*pool, error) {
	table := &routing{byKey: make(map[routeKey]*pool, len(routes))}
	kept := make(map[*pool]bool)
	for _, r := range routes {
		if old := current.find(r); old != nil {
			old.repin(r)
			kept[old] = true
			table.add(r.key(), old)
			continue
		}
		if old := current.resizable(r); old != nil {
			// Only the size changed: the pool and its connections stay,
			// rather than a second pool opening beside them.
			old.resize(r)
			kept[old] = true
			table.add(r.key(), old)
			continue
		}
		pl, err := newPool(p, r)
		if err != nil {
			for _, opened := range table.pools {
				if !kept[opened] {
					opened.close()
				}
			}
			return nil, nil, err
		}
		table.add(r.key(), pl)
	}

	for _, pl := range table.pools {
		p.track(pl)
	}

	var dropped []*pool
	if current != nil {
		for _, pl := range current.pools {
			if !kept[pl] {
				dropped = append(dropped, pl)
			}
		}
	}
	return table, dropped, nil
}

// track adds a pool to the set Close shuts.
func (p *Proxy) track(pl *pool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.live[pl] = struct{}{}
}

// forget removes a closed pool from the set Close shuts.
func (p *Proxy) forget(pl *pool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.live, pl)
}

// Reload applies a new configuration without dropping a connected client. It
// changes the routes (Upstream, Routes, Pool) and re-reads the Userlist;
// anything else needs a restart, and a config that changes it is refused.
//
// A route that is unchanged keeps its pool and its open connections. A route
// that changed, or went, is retired: clients already on it finish there, and
// new clients take the new route. A client the new routes do not serve is
// refused from its next connection on.
func (p *Proxy) Reload(next Config) error {
	next = next.WithDefaults()
	if err := next.Validate(); err != nil {
		return err
	}
	if !p.config.sameListeners(next) {
		return errors.New("pgproxy: Reload changes the routes and the client credentials only; restart to change anything else")
	}
	users, err := loadUserlist(next.Userlist)
	if err != nil {
		return err
	}
	asker, err := newAuthLookup(next)
	if err != nil {
		return err
	}

	p.reloading.Lock()
	defer p.reloading.Unlock()
	if p.closing.Load() {
		return errClosing
	}
	table, dropped, err := p.route(next.routes(), p.routing.Load())
	if err != nil {
		return err
	}
	p.routing.Store(table)
	p.users.Store(&users)
	if old := p.lookup.Swap(asker); old != nil {
		old.close()
	}
	p.config.Upstream, p.config.Routes, p.config.Pool = next.Upstream, next.Routes, next.Pool
	p.config.Userlist, p.config.AuthLookup, p.config.AuthQuery = next.Userlist, next.AuthLookup, next.AuthQuery
	for _, pl := range dropped {
		pl.retire()
	}
	return nil
}

// enter finds the pool for a client and counts the client in. Nil means no route
// serves it. A pool retired between the lookup and the count is passed over
// for whatever the routing says now. keys are what the client proved when it
// signed in, which a ClientLogin route signs in to the server with.
func (p *Proxy) enter(database, user string, keys *scramKeys) *pool {
	for {
		pl := p.routing.Load().lookup(database, user)
		if pl == nil {
			return nil
		}
		if pl.core == nil {
			client, retired := pl.forClient(user, keys)
			if retired {
				continue
			}
			if pl = client; pl == nil {
				return nil
			}
		}
		if pl.enter() {
			return pl
		}
	}
}

// credential is the verifier a client is checked against: the userlist's, or
// what AuthLookup finds in PostgreSQL. False means neither has one.
func (p *Proxy) credential(ctx context.Context, user string) (verifier, bool) {
	if v, ok := p.users.Load().lookup(user); ok {
		return v, true
	}
	if asker := p.lookup.Load(); asker != nil {
		return asker.verifier(ctx, user)
	}
	return verifier{}, false
}

// newAuthLookup is the config's AuthLookup, or nil without one.
func newAuthLookup(config Config) (*lookup, error) {
	if config.AuthLookup == "" {
		return nil, nil
	}
	return newLookup(config.AuthLookup, config.AuthQuery)
}

// Listen binds the listening socket, so a caller can learn the address before
// serving. Useful when the port is chosen by the kernel.
func (p *Proxy) Listen() error {
	listener, err := net.Listen("tcp", p.config.Listen)
	if err != nil {
		return err
	}
	if p.config.ListenUnix != "" {
		unix, err := listenUnix(p.config.ListenUnix)
		if err != nil {
			_ = listener.Close()
			return err
		}
		p.unix = unix
	}
	p.listener = listener
	return nil
}

// Addr reports the address being served.
func (p *Proxy) Addr() net.Addr {
	return p.listener.Addr()
}

// Serve accepts clients until Close. It binds first if Listen has not been called.
func (p *Proxy) Serve() error {
	if p.listener == nil {
		if err := p.Listen(); err != nil {
			return err
		}
	}
	if err := p.startWorkers(); err != nil {
		return err
	}
	if p.closing.Load() {
		return nil
	}
	for _, pl := range p.routing.Load().pools {
		pl.warm(p.ctx)
	}
	if p.unix != nil {
		p.wg.Go(func() { _ = p.acceptFrom(p.unix) })
	}
	return p.acceptFrom(p.listener)
}

// acceptFrom accepts clients from one listener until Close.
func (p *Proxy) acceptFrom(listener net.Listener) error {
	for {
		conn, err := listener.Accept()
		if err != nil {
			if p.closing.Load() {
				return nil
			}
			return err
		}
		p.accept(conn)
	}
}

// accept starts a session, or turns the client away if the proxy is full.
//
// Refusing is the right answer at the limit. A session is cheap but not free, and
// each one is a descriptor, so accepting without bound converts a burst of
// clients into exhaustion of one or the other — the failure mode a pooler exists
// to prevent.
func (p *Proxy) accept(conn net.Conn) {
	select {
	case p.clients <- struct{}{}:
	default:
		p.refuse(conn)
		return
	}

	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}

	key, err := newCancelKey()
	if err != nil {
		<-p.clients
		conn.Close()
		return
	}

	// The goroutine lasts only as long as the handshake. An adopted client keeps
	// its slot until its session closes; anything else gives it back here.
	p.wg.Go(func() {
		if !newHandshake(p, conn, key).serve() {
			<-p.clients
		}
	})
}

// startWorkers brings up the poller and one worker per core. It is idempotent,
// and does nothing once Close has begun.
func (p *Proxy) startWorkers() error {
	p.starting.Lock()
	defer p.starting.Unlock()
	if p.started || p.closing.Load() {
		return nil
	}

	poller, err := newPoller()
	if err != nil {
		return err
	}
	var pipe [2]int
	if err := syscall.Pipe(pipe[:]); err != nil {
		poller.close()
		return err
	}
	for _, fd := range pipe {
		syscall.CloseOnExec(fd)
		_ = syscall.SetNonblock(fd, true)
	}
	if err := poller.addLevel(pipe[0]); err != nil {
		poller.close()
		_ = syscall.Close(pipe[0])
		_ = syscall.Close(pipe[1])
		return err
	}

	p.poller, p.wakeR, p.wakeW = poller, pipe[0], pipe[1]
	p.started = true

	count := runtime.GOMAXPROCS(0)
	p.reserve = make(chan struct{}, count)
	p.halt = make(chan struct{})

	for i := range count {
		w := newWorker(p)
		w.watch = i == 0
		p.workers.Go(w.run)
	}
	return nil
}

// callReserve brings one parked worker in. It is called by a worker that took
// as many events as it had room for, which means more are waiting behind them.
func (p *Proxy) callReserve() {
	if p.parked.Load() == 0 {
		return
	}
	select {
	case p.reserve <- struct{}{}:
	default:
	}
}

// park takes a reserve worker out of service until it is called for or the
// proxy stops. A call that arrives just before the worker parks is not lost:
// the channel holds it.
func (p *Proxy) park() {
	p.parked.Add(1)
	select {
	case <-p.reserve:
	case <-p.halt:
	}
	p.parked.Add(-1)
}

// post runs work on a worker. It reports false once the proxy has shut its
// workers down, in which case the work will never run and the caller keeps
// whatever it was handing over.
func (p *Proxy) post(work func(*worker)) bool {
	p.inboxMu.Lock()
	defer p.inboxMu.Unlock()

	if p.inboxClosed {
		return false
	}
	p.inbox = append(p.inbox, work)

	// Written under the lock that Close takes before it closes the pipe, so the
	// byte cannot land in whatever socket has since been given the number.
	_, _ = syscall.Write(p.wakeW, []byte{0})
	return true
}

// runInbox runs posted work on the worker that was woken for it.
func (p *Proxy) runInbox(w *worker) {
	// While stopping, the pipe is left readable on purpose: it is what wakes
	// every other worker so that each sees the proxy is stopping.
	if p.stopping.Load() {
		return
	}

	var scratch [64]byte
	for {
		n, err := syscall.Read(p.wakeR, scratch[:])
		if n < len(scratch) || err != nil {
			break
		}
	}
	p.drainInbox(w)
}

func (p *Proxy) drainInbox(w *worker) {
	p.inboxMu.Lock()
	posted := p.inbox
	p.inbox = nil
	p.inboxMu.Unlock()

	for _, work := range posted {
		work(w)
	}
}

// adopt turns an authenticated connection into a session the workers serve.
// early is whatever the client sent beyond its handshake.
// replicate opens a dedicated server connection for a replication client.
//
// It is not taken from the pool and never returns to it. Logical replication
// cannot be pooled: CopyBoth never yields a transaction boundary, and a slot
// admits one walsender. So the proxy does for such a client what PgBouncer does,
// which is get out of the way — one client, one server connection, bytes passed
// through until either end hangs up.
//
// The count is taken before dialing so that a burst of clients cannot open more
// connections than the bound while their dials are still in flight.
func (p *Proxy) replicate(ctx context.Context, pl *pool, mode, name string) (*backend, error) {
	limit := int32(p.config.MaxReplicationClients)
	if limit == 0 {
		return nil, errReplicationDisabled
	}
	if p.replicating.Add(1) > limit {
		p.replicating.Add(-1)
		return nil, errReplicationFull
	}

	ctx, cancel := context.WithTimeout(ctx, replicationDialTimeout)
	defer cancel()

	target, err := pl.driver.Replicate(ctx, mode, name)
	if err != nil {
		p.replicating.Add(-1)
		// The cause is not wrapped: a dial error can quote the connection
		// string, and this one travels towards a client.
		return nil, errReplicationUnavailable
	}
	return target, nil
}

// endReplication closes a dedicated connection and gives its place back.
func (p *Proxy) endReplication(pl *pool, target *backend) {
	_ = pl.driver.Close(context.Background(), target)
	p.replicating.Add(-1)
}

// adopt hands an authenticated client to the event loop. pinned, when not nil,
// is a dedicated server connection the session holds for its whole life; if
// adopt fails it is still the caller's to close.
func (p *Proxy) adopt(conn net.Conn, key cancelKey, early []byte, pinned *backend, pl *pool, who clientIdentity) error {
	if p.closing.Load() {
		return errClosing
	}

	fd, link, err := takeOver(conn)
	if err != nil {
		return err
	}

	s := &session{
		proxy:       p,
		pool:        pl,
		key:         key,
		statements:  statements{limit: p.config.MaxPreparedStatements},
		user:        who.user,
		application: who.application,
		address:     who.address,
	}
	if rule, ok := pl.pins.current().always(who.user, who.application); ok {
		s.always = rule.String()
	}
	s.client.fd = fd
	s.client.secure(link)
	s.client.owner.Store(s)
	if len(early) > 0 {
		s.client.in = append([]byte(nil), early...)
		s.stalled = true
	}

	if pinned != nil {
		s.pinned = true
		s.backend = pinned
		pinned.sock.owner.Store(s)
	}

	p.register(s)
	if !p.socks.put(&s.client) {
		p.unregister(s)
		_ = syscall.Close(fd)
		return errTooManyDescriptors
	}

	// The pinned connection is listed before the client is, so that if it
	// cannot be, nothing is yet live to undo. From here its events may arrive on
	// any worker, which is why the session was complete before this line.
	if pinned != nil {
		if err := pinned.enlist(p.poller); err != nil {
			p.socks.drop(&s.client)
			p.unregister(s)
			_ = syscall.Close(fd)
			return err
		}
	}

	// Registering reports the socket's current readiness, so a query that
	// arrives before this returns is not missed.
	if err := p.poller.add(fd); err != nil {
		// A worker may already be serving the pinned connection's first event,
		// so the session is retired under its lock rather than out from under it.
		s.mu.Lock()
		s.closed = true
		s.backend = nil
		s.mu.Unlock()
		if pinned != nil {
			pinned.delist(p.poller)
			pinned.sock.owner.Store(nil)
		}

		p.socks.drop(&s.client)
		p.unregister(s)
		_ = syscall.Close(fd)
		return err
	}

	// What the client sent early is already out of the kernel, so no event will
	// ever announce it. Over TLS the same holds for any record crypto/tls read
	// past the end of the startup.
	if len(early) > 0 || link != nil {
		p.post(func(w *worker) { w.serve(s, s.advance) })
	}
	return nil
}

// departed is called by a session as it closes.
func (p *Proxy) departed(s *session) {
	p.unregister(s)
	s.pool.leave()
	<-p.clients
}

// background runs work that would block an event loop on a goroutine the proxy
// waits for at shutdown.
func (p *Proxy) background(work func()) {
	p.wg.Go(work)
}

// grant gives a checked-out backend to a session that was waiting for one.
func (p *Proxy) grant(s *session, handle pooling.Handle[*backend], from *worker) {
	matched := grant{to: s, handle: handle}
	if from != nil {
		from.grants = append(from.grants, matched)
		return
	}

	delivered := p.post(func(w *worker) {
		w.grants = append(w.grants, matched)
		w.deliver()
	})
	if !delivered {
		handle.Release()
	}
}

// refuse tells a client the proxy is full, in the protocol's own terms, so it
// reports a reason rather than an unexplained disconnect.
func (p *Proxy) refuse(conn net.Conn) {
	defer conn.Close()

	_ = conn.SetWriteDeadline(time.Now().Add(cancelTimeout))
	_, _ = conn.Write(errorResponse("FATAL", "53300", "too many clients already"))
}

// register makes a session reachable by its cancellation key.
func (p *Proxy) register(s *session) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sessions[s.key] = s
}

func (p *Proxy) unregister(s *session) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.sessions, s.key)
}

// cancel forwards a client's cancellation request to whichever backend is
// currently serving that session.
//
// The key a client holds is the proxy's, not the server's, so the request has to
// be translated. A key that matches nothing is ignored in silence: the request
// arrives unauthenticated, so answering it would confirm which keys are live.
func (p *Proxy) cancel(pid uint32, secret string) {
	p.mu.Lock()
	target := p.sessions[cancelKey{pid: pid, secret: secret}]
	p.mu.Unlock()

	if target == nil {
		return
	}
	target.mu.Lock()
	target.cancel()
	target.mu.Unlock()
}

// upgrade wraps a client connection in TLS.
func (p *Proxy) upgrade(conn net.Conn) *tls.Conn {
	return tls.Server(newHandoff(conn), p.tls)
}

// Stat reports the pools behind the proxy, every route's added together: real
// PostgreSQL connections, not clients. RouteStats has them one by one.
func (p *Proxy) Stat() gpool.Stat {
	var stats sumStat
	for _, pl := range p.connectionPools() {
		stats = append(stats, pl.core.Stat())
	}
	return stats
}

// RouteStats reports each route's pool and its queue, in the order the routes
// were given. A ClientLogin route reports a pool per user signed in so far,
// with User set to that user.
func (p *Proxy) RouteStats() []RouteStat {
	pools := p.connectionPools()
	out := make([]RouteStat, len(pools))
	for i, pl := range pools {
		out[i] = RouteStat{Database: pl.database, User: pl.user, Stat: pl.core.Stat(), Waiting: int(pl.waiters.count.Load()),
			Pinned: int(pl.pins.count.Load()), MaxPinned: int(pl.pinLimit()), PinsRefused: pl.pins.refused.Load(),
			Traffic: pl.traffic.read()}
		if pl.hosts != nil {
			out[i].Hosts = pl.hosts.stats()
		}
	}
	return out
}

// Pinned reports the clients holding a server connection between
// transactions for the session state on it, across every route.
func (p *Proxy) Pinned() []PinnedClient {
	var out []PinnedClient
	for _, pl := range p.connectionPools() {
		out = append(out, pl.pins.list()...)
	}
	return out
}

// Traffic reports the transactions and queries relayed since the proxy
// started, across every route, including those a Reload has since replaced.
// RouteStats has them route by route.
func (p *Proxy) Traffic() Traffic {
	return p.traffic.read()
}

// Clients reports how many client sessions are currently connected.
func (p *Proxy) Clients() int {
	return len(p.clients)
}

// Waiting reports how many client sessions are queued for a server
// connection: in a transaction, with every pooled connection busy. A number
// that stays above zero is the sign MaxConns is too low for the load.
func (p *Proxy) Waiting() int {
	waiting := 0
	for _, pl := range p.connectionPools() {
		waiting += int(pl.waiters.count.Load())
	}
	return waiting
}

// connectionPools is every routed pool that holds connections, a ClientLogin
// route's pool per user in its place.
func (p *Proxy) connectionPools() []*pool {
	var out []*pool
	for _, pl := range p.routing.Load().pools {
		out = append(out, pl.members()...)
	}
	return out
}

// Close stops accepting, ends every session, and drains the pool. It is
// idempotent.
func (p *Proxy) Close() {
	if p.closing.Swap(true) {
		return
	}

	p.stop()
	if p.listener != nil {
		_ = p.listener.Close()
	}
	if p.unix != nil {
		_ = p.unix.Close()
	}

	// Under the lock, so a Serve still starting has either finished, and is
	// shut down here, or will see closing and not start at all.
	p.starting.Lock()
	started := p.started
	p.starting.Unlock()
	if started {
		p.shutdown()
	}

	p.wg.Wait()

	// Serialised with Reload, which may be opening pools of its own.
	p.reloading.Lock()
	defer p.reloading.Unlock()
	p.mu.Lock()
	open := make([]*pool, 0, len(p.live))
	for pl := range p.live {
		open = append(open, pl)
	}
	p.mu.Unlock()
	for _, pl := range open {
		pl.close()
	}
	if asker := p.lookup.Load(); asker != nil {
		asker.close()
	}
}

// clientTLS builds the TLS configuration for the client side, if one was asked for.
func clientTLS(config Config) (*tls.Config, error) {
	if config.TLSCert == "" {
		return nil, nil
	}

	certificate, err := tls.LoadX509KeyPair(config.TLSCert, config.TLSKey)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{certificate},
		MinVersion:   tls.VersionTLS12,
		// Full-size records: see upstream.encrypt.
		DynamicRecordSizingDisabled: true,
	}, nil
}

// newCancelKey generates a session's cancellation key.
//
// It must be unguessable: anyone who can reach the listener and produce a valid
// key can cancel a stranger's query, and the request carries no other proof.
func newCancelKey() (cancelKey, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return cancelKey{}, err
	}
	return cancelKey{
		pid:    binary.BigEndian.Uint32(buf[:4]),
		secret: string(buf[4:]),
	}, nil
}

// randomSecret produces the throwaway password behind the decoy verifier.
func randomSecret() string {
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		// crypto/rand does not fail on any supported platform; if it somehow
		// does, a decoy nobody can authenticate against is still the safe answer.
		return string(buf[:])
	}
	return string(buf[:])
}

// shutdown stops the workers and closes every session.
func (p *Proxy) shutdown() {
	// The wake pipe is written once and, while stopping, never drained, so it
	// stays readable until every worker has woken and seen the flag.
	p.stopping.Store(true)
	p.inboxMu.Lock()
	_, _ = syscall.Write(p.wakeW, []byte{0})
	p.inboxMu.Unlock()
	close(p.halt)
	p.workers.Wait()

	// With no workers left, this goroutine is the only one serving sessions and
	// stands in for one. Work posted before the door closed is still owed: a
	// backend on its way to a session has to be given back by someone.
	last := newWorker(p)
	p.inboxMu.Lock()
	p.inboxClosed = true
	p.inboxMu.Unlock()
	p.drainInbox(last)

	// Handshakes and dials still running finish against a closed inbox, and
	// only then is the set of sessions final.
	p.wg.Wait()

	for fd := range p.socks.slots {
		sk := p.socks.get(fd)
		if sk == nil || sk.backend != nil {
			continue
		}
		if s := sk.owner.Load(); s != nil {
			last.serve(s, s.close)
		}
	}

	p.poller.close()
	_ = syscall.Close(p.wakeR)
	_ = syscall.Close(p.wakeW)
}
