// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/gsoultan/nextar/pkg/pooling"
)

// pool is one route's server connections, and the sessions queued for them.
//
// A session keeps the pool it was routed to for its whole life, so a Reload
// that changes a route moves new clients and leaves connected ones where they
// are. The replaced pool is retired: it serves the sessions it has and closes
// when the last of them leaves.
type pool struct {
	proxy *Proxy

	// route is what the pool runs, and moves only with a Reload that resizes
	// it, under mu and the proxy's reloading lock. database and user are the
	// part that never moves, for whatever reads the pool without either.
	route    Route
	database string
	user     string

	core   *pooling.Core[*backend]
	driver *backendDriver

	// waiters is the sessions queued for a backend, and growing counts the
	// goroutines currently dialing one for them.
	waiters waiters
	growing atomic.Int32

	// sessions counts the clients routed here, including those still in their
	// handshake. retired says a Reload replaced this pool, and closed that it
	// has been shut, which happens once.
	sessions atomic.Int32
	retired  atomic.Bool
	closed   atomic.Bool

	// clients is a ClientLogin route's pools, one per user, made as each user
	// first signs in. Such a route has no connections of its own: core and
	// driver are nil, and it is the pool for no session. mu guards clients
	// and orders their creation against retire.
	mu      sync.Mutex
	clients map[string]*pool

	// pins is the sessions holding a connection between transactions for
	// the session state on it, and the Pinning they are held under.
	pins pins

	// hosts is the route's servers when it has several or a Target; a
	// ClientLogin route's per-user pools share their route's.
	hosts *hostSet

	// traffic is what this pool's sessions have been answered.
	traffic tally
}

// newPool parses the route's upstream and opens its engine. Nothing is dialed.
func newPool(p *Proxy, route Route) (*pool, error) {
	if route.ClientLogin {
		// Parsed now all the same, so a bad connection string stops the
		// proxy from starting rather than failing the first login.
		upstream, err := parseTarget(route.Upstream)
		if err != nil {
			return nil, err
		}
		hosts, err := newHostSet(route, upstream)
		if err != nil {
			return nil, err
		}
		pl := &pool{proxy: p, route: route, database: route.Database, user: route.User, clients: make(map[string]*pool), hosts: hosts}
		pl.pins.setPolicy(route.pinning())
		return pl, nil
	}
	upstream, err := parseUpstream(route.Upstream)
	if err != nil {
		return nil, err
	}
	hosts, err := newHostSet(route, upstream)
	if err != nil {
		return nil, err
	}
	return openPool(p, route, &backendDriver{upstream: upstream, hosts: hosts})
}

// openPool opens the engine for a route's connections.
func openPool(p *Proxy, route Route, driver *backendDriver) (*pool, error) {
	driver.maxPrepared, driver.socks = p.config.MaxPreparedStatements, p.socks
	core, err := pooling.New(driver, route.Pool)
	if err != nil {
		return nil, err
	}
	pl := &pool{proxy: p, route: route, database: route.Database, user: route.User, core: core, driver: driver, hosts: driver.hosts}
	pl.pins.setPolicy(route.pinning())
	return pl, nil
}

// forClient is the pool of a ClientLogin route that signs in as user, made on
// first use. keys are the ones the user has just proved, and replace older
// ones, so a role whose password changed signs in with the new password's from
// its next dial. retired means the route was retired, and the caller looks
// again; nil without it means there is no pool to give.
func (pl *pool) forClient(user string, keys *scramKeys) (client *pool, retired bool) {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	if pl.retired.Load() {
		return nil, true
	}
	if keys == nil {
		return nil, false
	}
	if client := pl.clients[user]; client != nil {
		client.driver.keys.Store(keys)
		return client, false
	}

	// The route's upstream was parsed when the route was made, so this does
	// not fail on a bad connection string; the engine refuses only a config
	// that was already validated.
	upstream, err := parseTarget(pl.route.Upstream)
	if err != nil {
		return nil, false
	}
	driver := &backendDriver{upstream: upstream, user: user, hosts: pl.hosts}
	driver.keys.Store(keys)
	route := pl.route
	route.User = user
	client, err = openPool(pl.proxy, route, driver)
	if err != nil {
		return nil, false
	}
	pl.proxy.track(client)
	pl.clients[user] = client
	return client, false
}

// resizableTo reports whether next differs from the route only in a pool size
// this pool's engines can move to without being replaced.
func (pl *pool) resizableTo(next Route) bool {
	current := pl.route
	limit, size := current.Pool.MaxConnsLimit, next.Pool.MaxConns
	current.Pool.MaxConns, current.Pool.MaxConnsLimit = 0, 0
	next.Pool.MaxConns, next.Pool.MaxConnsLimit = 0, 0
	return current.sameServer(next) && size <= limit
}

// resize moves the pool's ceiling, and every per-user pool's, to route's. A
// connected client stays where it is: a smaller ceiling is reached as
// connections are released, never by taking one away.
func (pl *pool) resize(route Route) {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	pl.route = route
	pl.pins.setPolicy(route.pinning())
	if pl.core != nil {
		_ = pl.core.SetMaxConns(route.Pool.MaxConns)
	}
	for user, client := range pl.clients {
		client.route = route
		client.route.User = user
		client.pins.setPolicy(route.pinning())
		_ = client.core.SetMaxConns(route.Pool.MaxConns)
	}
}

// repin applies a route's Pinning to a pool kept by a Reload, and to every
// per-user pool of it. Sessions already pinned stay pinned; a lower cap
// refuses new pins until the count is under it.
func (pl *pool) repin(route Route) {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	pl.route.Pinning = route.Pinning
	pl.pins.setPolicy(route.pinning())
	for _, client := range pl.clients {
		client.route.Pinning = route.Pinning
		client.pins.setPolicy(route.pinning())
	}
}

// pinningOn reports whether sessions of this pool are read for session state.
func (pl *pool) pinningOn() bool {
	p := pl.pins.policy.Load()
	return p != nil && !p.Off
}

// members is the pools that hold this route's connections: itself, or a
// ClientLogin route's pool for each user.
func (pl *pool) members() []*pool {
	if pl.core != nil {
		return []*pool{pl}
	}
	pl.mu.Lock()
	defer pl.mu.Unlock()
	out := make([]*pool, 0, len(pl.clients))
	for _, client := range pl.clients {
		out = append(out, client)
	}
	return out
}

// enter counts a session in. It reports false if the pool was retired before the
// session could be counted, and the caller looks the route up again.
func (pl *pool) enter() bool {
	pl.sessions.Add(1)
	if pl.retired.Load() {
		pl.leave()
		return false
	}
	return true
}

// leave counts a session out, and closes a retired pool its last session left.
func (pl *pool) leave() {
	if pl.sessions.Add(-1) == 0 && pl.retired.Load() {
		pl.proxy.background(pl.close)
	}
}

// retire takes the pool out of routing. It closes now if nobody is on it, and
// otherwise when the last session leaves.
func (pl *pool) retire() {
	pl.mu.Lock()
	pl.retired.Store(true)
	clients := make([]*pool, 0, len(pl.clients))
	for _, client := range pl.clients {
		clients = append(clients, client)
	}
	pl.mu.Unlock()
	for _, client := range clients {
		client.retire()
	}
	if pl.sessions.Load() == 0 {
		pl.proxy.background(pl.close)
	}
}

// close shuts the engine, once.
func (pl *pool) close() {
	if pl.closed.Swap(true) {
		return
	}
	if pl.core != nil {
		pl.core.Close()
	}
	pl.proxy.forget(pl)
}

// handoff offers a just-released backend to the longest-waiting session.
//
// from is the worker doing the releasing, or nil off a worker. A worker delivers
// the connection itself as soon as it has finished with the session that
// released it, so on the path every query takes there is no wake-up and no
// thread switch between one client finishing and the next one starting.
func (pl *pool) handoff(from *worker) {
	for !pl.waiters.empty() {
		handle, ok := pl.core.TryAcquire()
		if !ok {
			pl.grow()
			return
		}
		if s := pl.waiters.pop(); s != nil {
			pl.proxy.grant(s, handle, from)
			return
		}
		// Everyone queued had already left. Returned rather than kept, and the
		// queue looked at again in case someone joined in the meantime.
		handle.Release()
	}
}

// restore returns a backend that turned out not to be needed, and passes it on.
func (pl *pool) restore(handle pooling.Handle[*backend], from *worker) {
	handle.Release()
	pl.handoff(from)
}

// grow dials another backend for the sessions that are waiting, if the pool has
// room for one.
//
// A waiter is normally served by the next release. That only works when there is
// a next release: a pool that has not yet opened its connections, or has just
// lost them, has nothing to release, and the engine only dials from Acquire —
// which blocks, and so cannot be called from a worker.
func (pl *pool) grow() {
	limit := pl.core.MaxConns()
	if pl.core.Stat().TotalConnections() >= limit {
		return
	}
	if pl.growing.Add(1) > limit {
		pl.growing.Add(-1)
		return
	}
	pl.proxy.background(pl.dial)
}

// dial acquires backends the blocking way on behalf of queued sessions, for as
// long as there are sessions queued and room to grow.
func (pl *pool) dial() {
	p := pl.proxy
	defer func() {
		pl.growing.Add(-1)
		// Someone may have queued and been turned away by the limit on dialers
		// in the instant this one decided to stop.
		if !pl.waiters.empty() && !p.closing.Load() {
			pl.handoff(nil)
		}
	}()

	for !pl.waiters.empty() && !p.closing.Load() {
		handle, err := pl.core.Acquire(p.ctx)
		s := pl.waiters.pop()

		switch {
		case err != nil && s != nil:
			// One failed dial answers one waiter. The rest each get their own
			// attempt, so a server that comes back mid-queue serves whoever is
			// still waiting.
			p.post(func(w *worker) { w.serve(s, s.refused) })
		case err != nil:
			return
		case s == nil:
			handle.Release()
		default:
			p.grant(s, handle, nil)
		}

		if pl.core.Stat().TotalConnections() >= pl.core.MaxConns() {
			return
		}
	}
}

// sendCancel asks the server to cancel whatever the backend with this key is
// running.
func (pl *pool) sendCancel(server *upstream, pid uint32, secret []byte) {
	ctx, done := context.WithTimeout(pl.proxy.ctx, cancelTimeout)
	defer done()
	_ = pl.driver.cancel(ctx, server, pid, secret)
}

// parameters reports the server settings replayed to clients during startup.
func (pl *pool) parameters() map[string]string {
	if statuses := pl.driver.params.Load(); statuses != nil {
		return *statuses
	}
	return nil
}

// warm opens one backend and immediately lets it go, so the server's settings
// are known before any client is told about them.
//
// Those settings are captured from a real connection rather than invented, which
// leaves nothing to say until the pool has opened one. A client that connected
// first was handed an empty set — survivable over the extended protocol, and
// refused outright by pgx's simple protocol, which will not run without
// standard_conforming_strings.
//
// Best effort, and bounded: a proxy started before its server must still start,
// and a server that is unreachable now may not be later. Whoever finds the set
// still empty asks again.
func (pl *pool) warm(ctx context.Context) {
	if pl.core == nil || pl.parameters() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, warmTimeout)
	defer cancel()

	handle, err := pl.core.Acquire(ctx)
	if err != nil {
		return
	}
	handle.Release()

	// Released outside a session, so nobody else will offer it to the queue.
	pl.handoff(nil)
}
