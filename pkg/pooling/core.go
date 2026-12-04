// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pooling

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gsoultan/nextar/pkg/gpool"
)

const (
	// connCloseTimeout bounds the graceful close of a single connection.
	connCloseTimeout = 5 * time.Second
	// closeDrainTimeout bounds how long Close waits for checked-out connections.
	closeDrainTimeout = 30 * time.Second
)

// ErrClosed is returned by Acquire once Close has been called.
var ErrClosed = errors.New("gpool/pooling: pool is closed")

// Core is the vendor-agnostic pooling engine.
//
// Capacity is enforced twice, because the two bounds are not the same thing:
//
//   - A permit set of MaxConns tokens bounds how many callers hold a connection
//     at once. A permit is held for as long as a connection is checked out.
//   - A reservation on the total count bounds how many connections exist at all.
//
// The permit alone is not sufficient for the second bound. A permit released by
// one caller creates no ordering with respect to a different caller's freshly
// pooled connection, so a caller can hold a permit, fail to see an idle
// connection that already exists, and dial a surplus one. See take.
//
// All methods are safe for concurrent use, and Close is idempotent.
type Core[C any] struct {
	driver Driver[C]

	// readiness is set when the driver implements ReadinessChecker. Resolved
	// once at construction rather than type-asserted on every release, which
	// is a hot path.
	readiness ReadinessChecker[C]

	config  Config
	permits *permits
	shards  [shardCount]shard[C]

	// hot is the shard the most recently released connection went back to,
	// which is where the next checkout looks first. See popIdle.
	hot atomic.Int32

	// maxConns is the live ceiling. It starts at Config.MaxConns and moves with
	// SetMaxConns, so it is read rather than the immutable config value anywhere
	// capacity is enforced or reported.
	maxConns atomic.Int32

	// clock is read on every acquire and release, so it is cached rather than
	// asked of the system each time.
	clock *coarseClock

	totalConns atomic.Int32

	// checkedOut is the exact number of connections held by callers. Deriving it
	// as total-idle instead samples two counters independently, which reads high
	// while the background warm-up is mid-flight — and a caller ranking backends
	// by load multiplies by this number.
	checkedOut atomic.Int32

	// waiting is how many callers are parked for a permit right now. The
	// cumulative counters cannot answer "is the pool short *at this moment*",
	// which is the question a dashboard and an autoscaler both ask.
	waiting atomic.Int32

	// Cumulative acquisition counters. Occupancy alone cannot distinguish a pool
	// that is merely busy from one that is too small; these can.
	acquireCount         atomic.Int64
	acquireWaitNanos     atomic.Int64
	emptyAcquireCount    atomic.Int64
	canceledAcquireCount atomic.Int64

	// Cumulative discard counters, indexed by the reason. Acquisition counters
	// say how hard callers are competing for the pool; these say what is
	// happening to what they are competing for, which is a different question and
	// often the one with the answer in it.
	discarded [discardCount]atomic.Int64

	// resizeMu serialises SetMaxConns. The ceiling and the permit set are two
	// separate publications, and take() reasons across both: a caller holding a
	// permit implies fewer than MaxConns others hold one, so it may yield and
	// retry rather than dial above the ceiling. Two callers resizing at once
	// could interleave their publications and leave the pair disagreeing
	// permanently, at which point the surplus permit holders spin in that retry
	// loop against a ceiling that will never admit them. The window is two
	// instructions wide, which makes it rare rather than impossible.
	resizeMu sync.Mutex

	closed    atomic.Bool
	closeOnce sync.Once
	bgCtx     context.Context
	bgCancel  context.CancelFunc
	bgDone    chan struct{}
}

// New creates a pooling engine for the given driver. It validates the
// configuration but does not dial: connections are established lazily on Acquire,
// and in the background up to MinConns.
func New[C any](driver Driver[C], config Config) (*Core[C], error) {
	if driver == nil {
		return nil, fmt.Errorf("%w: driver is required", ErrInvalidConfig)
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	config = config.WithDefaults()

	ctx, cancel := context.WithCancel(context.Background())
	c := &Core[C]{
		driver:   driver,
		config:   config,
		permits:  newPermits(config.MaxConns, config.MaxConnsLimit),
		clock:    newCoarseClock(),
		bgCtx:    ctx,
		bgCancel: cancel,
		bgDone:   make(chan struct{}),
	}

	if rc, ok := driver.(ReadinessChecker[C]); ok {
		c.readiness = rc
	}

	c.maxConns.Store(config.MaxConns)

	go c.maintain()
	return c, nil
}

// Config returns the effective configuration, with defaults applied.
//
// Config.MaxConns is the value the pool started with. Use MaxConns for the
// ceiling in force now, which SetMaxConns may have moved.
func (c *Core[C]) Config() Config {
	return c.config
}

// MaxConns returns the ceiling currently in force.
func (c *Core[C]) MaxConns() int32 {
	return c.maxConns.Load()
}

// SetMaxConns changes how many connections the pool may hand out, within
// [MinConns, MaxConnsLimit]. It never blocks.
//
// Raising the ceiling takes effect immediately. Lowering it cannot reclaim a
// permit a caller is holding — waiting for one would make this block on user
// code — so the shortfall is remembered and paid by the next releases. Callers
// already holding a connection keep it; the pool simply stops replacing them
// until it is back under the new ceiling.
//
// Idle connections above the new ceiling are closed here rather than left to the
// reaper, because MaxConnIdleTime is typically minutes and the reason to lower a
// ceiling is usually to stop loading the database now.
func (c *Core[C]) SetMaxConns(n int32) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if n < c.config.MinConns {
		return fmt.Errorf("%w: MaxConns (%d) must not be below MinConns (%d)",
			ErrInvalidConfig, n, c.config.MinConns)
	}
	if n > c.config.MaxConnsLimit {
		return fmt.Errorf("%w: MaxConns (%d) exceeds MaxConnsLimit (%d); raise the limit at construction",
			ErrInvalidConfig, n, c.config.MaxConnsLimit)
	}

	// Serialised so the ceiling and the permit set move as one. Within that,
	// order still matters: publish the ceiling before handing out permits, so a
	// caller that wins a fresh permit cannot then pass a stale check in
	// reserveSlot and dial above the new ceiling.
	//
	// trimIdle stays inside the lock even though it closes connections. It
	// compares against the target it was given, so running it against a ceiling
	// another caller has already moved would trim to the wrong number.
	c.resizeMu.Lock()
	defer c.resizeMu.Unlock()

	c.maxConns.Store(n)
	c.permits.resize(n)
	c.trimIdle(n)
	return nil
}

// trimIdle closes idle connections while the pool owns more than n in total.
func (c *Core[C]) trimIdle(n int32) {
	for c.totalConns.Load() > n {
		ic, _, ok := c.popIdle()
		if !ok {
			// Whatever remains is checked out. It is judged again on release,
			// which re-reads the ceiling, so no surplus survives indefinitely.
			return
		}
		c.destroy(ic, discardEvicted)
	}
}

// EvictIdle closes every idle connection and reports how many it closed.
// Checked-out connections are untouched and are judged when they are released.
//
// This exists because "the connections I hold are no longer the right ones" is a
// state the caller can know about and the pool cannot: a backend that changed
// role, a rotated credential, a failover that kept the address. Closing the whole
// pool and rebuilding it throws away connections that are still fine, and
// emulating this by acquiring each idle connection in turn races with callers
// doing real work.
func (c *Core[C]) EvictIdle() int {
	if c.closed.Load() {
		return 0
	}

	evicted := 0
	everything := func(*idleConn[C]) bool { return true }
	for i := range c.shards {
		for _, ic := range c.shards[i].takeIf(everything) {
			c.destroy(ic, discardEvicted)
			evicted++
		}
	}
	return evicted
}

// Acquire checks out a connection, blocking until one is available, the context
// is cancelled, or the pool is closed. The caller must Release the handle.
func (c *Core[C]) Acquire(ctx context.Context) (Handle[C], error) {
	if c.closed.Load() {
		return Handle[C]{}, ErrClosed
	}
	if err := c.acquirePermit(ctx); err != nil {
		return Handle[C]{}, err
	}
	// Close may have run while this caller was queued for a permit.
	if c.closed.Load() {
		c.permits.release()
		return Handle[C]{}, ErrClosed
	}

	ic, idx, err := c.take(ctx)
	if err != nil {
		c.permits.release()
		return Handle[C]{}, err
	}
	c.checkedOut.Add(1)
	return Handle[C]{core: c, idle: ic, conn: ic.conn, shardIdx: idx}, nil
}

// TryAcquire checks out an idle connection if one can be had without waiting,
// and reports whether it did. The caller must Release the handle it is given.
//
// It never blocks on a permit and never dials, so a miss means only "not right
// now": the pool may be at its ceiling with everything checked out, or it may
// have room to grow, which only Acquire will use. It exists for callers that
// cannot park — an event loop serving thousands of sockets on one thread has to
// keep serving them while it waits, so it tries here and queues the request
// itself on a miss.
//
// A dead or expired connection met on the way is destroyed, exactly as Acquire
// would, so a driver's Close must stay bounded.
func (c *Core[C]) TryAcquire() (Handle[C], bool) {
	if c.closed.Load() || !c.permits.tryAcquire() {
		return Handle[C]{}, false
	}
	// Close may have landed between the check and the permit.
	if c.closed.Load() {
		c.permits.release()
		return Handle[C]{}, false
	}

	ic, idx, ok := c.popIdle()
	if !ok {
		c.permits.release()
		return Handle[C]{}, false
	}
	c.acquireCount.Add(1)
	c.checkedOut.Add(1)
	return Handle[C]{core: c, idle: ic, conn: ic.conn, shardIdx: idx}, true
}

// take returns a connection for a caller that already holds a permit, either by
// reusing an idle one or by establishing a new one.
//
// Holding a permit is not on its own enough to bound the total number of
// connections. A permit released by one caller establishes no ordering with
// respect to a *different* caller's freshly pooled connection, so a probe can
// legitimately miss an idle connection that already exists and dial a surplus
// one. Reserving a slot in the total count is what makes MaxConns an actual
// ceiling on connections to the server rather than only on concurrent checkouts.
func (c *Core[C]) take(ctx context.Context) (*idleConn[C], int, error) {
	for {
		if ic, idx, ok := c.popIdle(); ok {
			return ic, idx, nil
		}

		if c.reserveSlot() {
			ic, err := c.connect(ctx)
			if err != nil {
				c.releaseSlot()
				return nil, 0, err
			}
			return ic, int(rand.UintN(shardCount)), nil
		}

		// At the ceiling with nothing visible to probe. Because this caller holds
		// a permit, fewer than MaxConns others can hold one, so at least one of
		// the existing connections is idle or on its way there — it just has not
		// become visible yet. Yield and look again rather than exceed the ceiling.
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		runtime.Gosched()
	}
}

// reserveSlot claims room for one more connection, reporting false at the ceiling.
func (c *Core[C]) reserveSlot() bool {
	for {
		current := c.totalConns.Load()
		if current >= c.maxConns.Load() {
			return false
		}
		if c.totalConns.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

// releaseSlot gives back a reservation that was not turned into a connection.
func (c *Core[C]) releaseSlot() {
	c.totalConns.Add(-1)
}

// acquirePermit takes a permit and records what it cost.
//
// Only the blocking path is timed. An acquisition served immediately has no wait
// to measure, and reading the clock there would cost more than the metric is
// worth on a path that is otherwise a couple of hundred nanoseconds.
func (c *Core[C]) acquirePermit(ctx context.Context) error {
	if c.permits.tryAcquire() {
		c.acquireCount.Add(1)
		return nil
	}

	start := time.Now()
	c.waiting.Add(1)
	err := c.permits.wait(ctx)
	c.waiting.Add(-1)
	if err != nil {
		c.canceledAcquireCount.Add(1)
		return err
	}

	c.acquireWaitNanos.Add(int64(time.Since(start)))
	c.emptyAcquireCount.Add(1)
	c.acquireCount.Add(1)
	return nil
}

// popIdle finds a usable idle connection, destroying any dead or expired ones it
// passes. Probing starts at a random shard: a shared round-robin counter would
// put every Acquire in the process on one contended cache line, which is exactly
// the contention the striping exists to remove.
func (c *Core[C]) popIdle() (*idleConn[C], int, bool) {
	now := c.clock.now()
	if ic, idx, ok := c.popHot(now); ok {
		return ic, idx, true
	}

	start := rand.UintN(shardCount)

	for i := range uint(shardCount) {
		idx := int((start + i) % shardCount)
		s := &c.shards[idx]
		for {
			ic := s.pop()
			if ic == nil {
				break
			}
			if !c.driver.Dead(ic.conn) && !ic.expired(now, c.config.MaxConnLifetime, c.config.MaxConnIdleTime) {
				return ic, idx, true
			}
			c.destroy(ic, c.whyUnusable(ic, now))
		}
	}
	return nil, 0, false
}

// popHot takes the most recently released connection, if it is still idle and
// its shard is not locked by someone else.
//
// Each shard is LIFO, but a checkout that started at a random shard took a
// random connection, so under light load the work rotated across every idle
// connection the pool had. Every query then met a server process that had
// been asleep, with cold caches, and no connection stayed idle long enough
// for MaxConnIdleTime to retire it. Measured through pgproxy, one client
// after a burst had opened sixteen backends waited 102 µs a query at the
// median against 84 before the burst; taking the hottest connection first
// keeps it at 85.
//
// The shard is only tried, never waited for: when callers are contending, the
// striping that spreads them across shards is worth more than which
// connection they get.
func (c *Core[C]) popHot(now time.Time) (*idleConn[C], int, bool) {
	idx := int(c.hot.Load())
	ic := c.shards[idx].tryPop()
	if ic == nil {
		return nil, 0, false
	}
	if c.driver.Dead(ic.conn) || ic.expired(now, c.config.MaxConnLifetime, c.config.MaxConnIdleTime) {
		c.destroy(ic, c.whyUnusable(ic, now))
		return nil, 0, false
	}
	return ic, idx, true
}

// release returns a connection to the pool, or destroys it if it is no longer fit
// to reuse. The permit is released last so a waiter never wakes up before the
// connection it is waiting for is visible.
func (c *Core[C]) release(ic *idleConn[C], shardIdx int) {
	c.checkedOut.Add(-1)
	defer c.permits.release()

	if c.closed.Load() {
		c.destroy(ic, discardClosed)
		return
	}
	if !c.recyclable(ic) {
		c.destroy(ic, c.whyUnusable(ic, c.clock.now()))
		return
	}

	// A shrink that landed while this connection was checked out is paid here.
	// The permit debt alone bounds concurrent *checkouts*; without this the pool
	// would keep the surplus connections open against the database, which is the
	// resource the ceiling exists to protect.
	if c.totalConns.Load() > c.maxConns.Load() {
		c.destroy(ic, discardEvicted)
		return
	}

	ic.idleSince = c.clock.now()
	c.shards[shardIdx].push(ic)
	c.hot.Store(int32(shardIdx))
}

// recyclable reports whether a returned connection is fit for the next caller.
func (c *Core[C]) recyclable(ic *idleConn[C]) bool {
	if c.driver.Dead(ic.conn) {
		return false
	}

	// A connection that never completed its protocol setup is destroyed rather
	// than pooled. Nothing downstream can tell it apart from a ready one, so
	// leaving it in the idle set turns one caller's abandoned acquisition into
	// a failed health check and an unhealthy backend.
	if c.readiness != nil && !c.readiness.Ready(ic.conn) {
		return false
	}

	// Building a deadline context costs four allocations and a runtime timer, so
	// a connection returned with nothing left on it pays none of it.
	if c.driver.NeedsCleanup(ic.conn) {
		ctx, cancel := context.WithTimeout(c.bgCtx, c.config.CleanupTimeout)
		clean := c.driver.Recyclable(ctx, ic.conn)
		cancel()

		if !clean {
			return false
		}
	}

	// Idle expiry is deliberately not checked here: the connection was in use
	// until this instant, so only its total lifetime can have run out.
	return !ic.expired(c.clock.now(), c.config.MaxConnLifetime, 0)
}

// whyUnusable names the reason a connection is being thrown away, for the sites
// that test several conditions at once.
//
// Ill health is checked first and wins ties. A connection that is both dead and
// past its lifetime is a connection that died — reporting it as a healthy
// recycle would hide exactly the signal these counters exist to surface.
func (c *Core[C]) whyUnusable(ic *idleConn[C], now time.Time) discard {
	if c.driver.Dead(ic.conn) {
		return discardUnhealthy
	}
	if ic.expired(now, c.config.MaxConnLifetime, c.config.MaxConnIdleTime) {
		return discardExpired
	}
	// Neither dead nor timed out, so it failed its readiness check or its reset.
	return discardUnhealthy
}

// connect establishes one new connection.
func (c *Core[C]) connect(ctx context.Context) (*idleConn[C], error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && c.config.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.config.ConnectTimeout)
		defer cancel()
	}

	conn, err := c.driver.Connect(ctx)
	if err != nil {
		return nil, err
	}

	// The slot was reserved by take before dialling, so the count is already
	// correct. Establishing a connection is not a hot path, so this one reading
	// of the clock is exact rather than cached.
	now := time.Now()
	return &idleConn[C]{conn: conn, createdAt: now, idleSince: now}, nil
}

// destroy closes a connection, records why, and drops it from the total count.
//
// The reason is what turns a churn rate into something actionable: a pool
// recycling on schedule and a pool losing connections to a failing server are
// indistinguishable in every other counter, and they want opposite responses.
func (c *Core[C]) destroy(ic *idleConn[C], why discard) {
	ctx, cancel := context.WithTimeout(context.Background(), connCloseTimeout)
	_ = c.driver.Close(ctx, ic.conn)
	cancel()

	c.discarded[why].Add(1)
	c.releaseSlot()
}

// maintain runs the background reaper and keeps the cached clock fresh.
func (c *Core[C]) maintain() {
	defer close(c.bgDone)

	c.warmUp()

	// The clock ticks regardless of whether health checking is enabled: the
	// acquire path reads it, so it must stay fresh even when nothing is reaped.
	clock := time.NewTicker(clockResolution)
	defer clock.Stop()

	var health <-chan time.Time
	if c.config.HealthCheckPeriod > 0 {
		ticker := time.NewTicker(c.config.HealthCheckPeriod)
		defer ticker.Stop()
		health = ticker.C
	}

	for {
		select {
		case <-c.bgCtx.Done():
			return
		case <-clock.C:
			c.clock.update()
		case <-health:
			c.reapExpired()
			c.warmUp()
		}
	}
}

// reapExpired closes idle connections that have outlived their bounds. Without it
// a pool that goes quiet after a failover keeps handing out connections to a
// server that no longer exists.
func (c *Core[C]) reapExpired() {
	now := c.clock.now()
	stale := func(ic *idleConn[C]) bool {
		return c.driver.Dead(ic.conn) || ic.expired(now, c.config.MaxConnLifetime, c.config.MaxConnIdleTime)
	}

	for i := range c.shards {
		for _, ic := range c.shards[i].takeIf(stale) {
			c.destroy(ic, c.whyUnusable(ic, now))
		}
	}
}

// warmUp tops the pool up to MinConns. Each connection is created while holding a
// permit so the MaxConns invariant still holds, and a dial failure ends the round
// rather than spinning against an unreachable server.
func (c *Core[C]) warmUp() {
	for c.config.MinConns > 0 && c.totalConns.Load() < c.config.MinConns {
		if c.closed.Load() {
			return
		}
		if err := c.permits.acquire(c.bgCtx); err != nil {
			return
		}
		if !c.reserveSlot() {
			c.permits.release()
			return
		}

		ic, err := c.connect(c.bgCtx)
		if err != nil {
			c.releaseSlot()
			c.permits.release()
			return
		}

		c.shards[rand.UintN(shardCount)].push(ic)
		c.permits.release()
	}
}

// Close shuts the pool down. It stops the reaper, waits briefly for checked-out
// connections to come back, and closes everything idle. It is idempotent, and it
// never blocks indefinitely: a connection still out when the drain window expires
// is closed by whoever eventually releases it.
func (c *Core[C]) Close() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.bgCancel()
		<-c.bgDone

		ctx, cancel := context.WithTimeout(context.Background(), closeDrainTimeout)
		c.permits.drain(ctx, c.maxConns.Load())
		cancel()

		for i := range c.shards {
			for _, ic := range c.shards[i].drain() {
				c.destroy(ic, discardClosed)
			}
		}
	})
}

// Stat reports current occupancy and cumulative acquisition counters. It is lock-free.
func (c *Core[C]) Stat() gpool.Stat {
	total := c.totalConns.Load()

	var idle int32
	for i := range c.shards {
		idle += c.shards[i].count.Load()
	}

	// total and the shard counters are sampled independently, so clamp rather
	// than report a nonsensical pair to a metrics backend.
	idle = min(idle, total)

	return Stat{
		total:     total,
		idle:      idle,
		active:    c.checkedOut.Load(),
		waiting:   c.waiting.Load(),
		maxConns:  c.maxConns.Load(),
		acquires:  c.acquireCount.Load(),
		waitNanos: c.acquireWaitNanos.Load(),
		empties:   c.emptyAcquireCount.Load(),
		canceled:  c.canceledAcquireCount.Load(),
		expired:   c.discarded[discardExpired].Load(),
		unhealthy: c.discarded[discardUnhealthy].Load(),
		evicted:   c.discarded[discardEvicted].Load(),
	}
}
