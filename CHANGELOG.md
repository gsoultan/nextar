# Changelog

All notable changes to this project are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Versioning policy

From `v1.0.0` the exported surface of `pkg/gpool`, `pkg/gpool/cdc`, `pkg/pooling`
and `pkg/sqldriver` is stable. A breaking change to any of them means `v2`, with
the module path change Go requires, not a minor release.

What that promise does *not* cover, deliberately:

- **Adding a field to a struct, or a value to `Op`.** `Event` has grown twice and
  will again. Consumers read it; nothing implements it.
- **A new optional capability interface.** `BulkCopier`, `Batcher`, `Notifier`,
  `Resizable`, `Lifecycle` and `ReplicationManager` are reached by type assertion
  precisely so that adding one breaks nobody.
- **Vendor `Config` structs**, which gain fields as their engines do.
- **`examples/`**, which is not part of the library.

Breaking changes are always listed under **Changed** or **Removed** with the
reason and the migration.

## [Unreleased]

### Changed

- `pgproxy` serves TLS on its event loop. Every `*tls.Conn` the proxy makes,
  to a client or to PostgreSQL, sits on a transport that is handed from the
  login to the loop, and a worker drives it directly. Before, each TLS
  connection was bridged through a socket pair by two goroutines: with both
  legs encrypted one client cost 161 µs of CPU a query, now 46, and at 3,000
  TLS clients the proxy holds 71 MiB instead of 319.
- `pooling.Core` hands out the most recently released idle connection first.
  A checkout used to start at a random shard, so under light load every query
  met a server process that had been asleep, and no connection idled long
  enough for `MaxConnIdleTime` to retire it. One client through pgproxy after
  a burst: 102 µs at the median before, 85 now, as before the burst.

- `pgproxy.Proxy.Reload` resizes a route's pool in place when only
  `Pool.MaxConns` changed and the new size is within `Pool.MaxConnsLimit`.
  Before, it replaced the pool, so connected clients stayed on the old size and
  a second set of backends opened beside the first.

### Added

- `pgproxy.Proxy.Traffic` and `RouteStat.Traffic`: the transactions and
  queries relayed since start, counted at each ReadyForQuery a server sends a
  client, as PgBouncer counts `xact_count` and `query_count`. A transaction is
  a server connection coming back idle; a query is each Query, Sync or
  FunctionCall answered. The proxy's own counts survive a `Reload` that
  replaces a route; a route's start again with its new pool. Read twice, they
  are transactions and queries per second. Two atomic adds per answer: 32
  clients of `SELECT 1` through 8 connections ran at the same rate within
  noise (about 37,500 a second either way).
- `pgproxy.Route.Hosts` and `Route.Target`: a route of several servers, a
  primary and its replicas. `TargetPrimary` sends each new connection to the
  server not in recovery, so a failover is followed with no change to the
  route; `TargetStandby` spreads connections over the replicas and falls back
  to the primary when none answers. The role is read from `in_hot_standby`
  (PostgreSQL 14+) or asked once per connection on older servers; a server
  whose dial failed is tried last for three seconds. `RouteStats` gains
  `Hosts` (`HostStat`). A cancellation goes to the server the backend is on.
- `pgproxy.Pinning` (`Config.Pinning`, `Route.Pinning`): session pinning in a
  transaction-mode pool. A statement that leaves session state (a session
  advisory lock, `LISTEN`, `SET`, `set_config`, a temporary table, a cursor
  `WITH HOLD`, SQL `PREPARE`) keeps its client on its server connection until a
  probe finds the state cleared; a client that leaves pinned has its connection
  reset with `DISCARD ALL`. `MaxPinned` caps it, refusing with `53300`;
  `Always` pins by user or `application_name`. On by default; `Off` disables.
  `Proxy.Pinned` lists pinned clients, and `RouteStats` gains `Pinned`,
  `MaxPinned` and `PinsRefused`. `Reload` applies a new policy live.
- CI runs the pgproxy tests against PostgreSQL 14 through 19 with a real
  server. They had only ever run without one in CI, where they skip.

### Added

- `pgproxy.Route` and `Config.Routes`: several databases, and users within them,
  on one listener, each with its own upstream and pool, as PgBouncer's
  `[databases]` section does. `AnyDatabase` is the fallback route. A database no
  route serves is refused with `3D000`. `Proxy.RouteStats` reports each route;
  `Stat` and `Waiting` sum them.
- `Config.ListenUnix`: serve a unix socket as well, taking over a stale socket
  file but never a live one.
- `Proxy.Reload`: change routes and the userlist without dropping clients.
  Unchanged routes keep their backends; a removed route's pool closes when its
  last client leaves.

- `Config.AuthLookup` and `Config.AuthQuery`: check a client the userlist does
  not name against the SCRAM verifier PostgreSQL holds for it, as PgBouncer's
  `auth_user` and `auth_query` do. The userlist becomes optional. md5 and
  password-less roles are refused.
- `Route.ClientLogin`: sign backends in as the connecting client with the SCRAM
  keys it proved, never its password, in a pool per user.

### Fixed

- `Proxy.Close` called while `Serve` was still starting its workers was a data
  race, and could leave the workers running.
- A replication client's walsender ran under the proxy's own `application_name`,
  because the dedicated connection was dialed with the upstream's settings and
  the `replication` parameter alone. The client's `application_name` is now
  passed through, so a CDC consumer that recognises its own slot holder by name
  (Hermod does, to reclaim a slot after a crash) finds it. A setting the
  connection carries itself now replaces the connection string's in the startup
  packet, rather than both being sent.

## [1.2.0] - 2026-11-30

### Added

- **`pkg/pgproxy`: the PostgreSQL pooler as a library.** The proxy that was
  `examples/gpoolproxy`'s `package main` is now an importable package, so a
  program can embed it rather than copy it: `pgproxy.New(Config)`, `Listen`,
  `Serve`, `Close`, and `Stat`, `Clients` and the new `Waiting` (sessions queued
  for a server connection) for monitoring. `HashPassword` makes a userlist
  verifier. Error messages now begin `pgproxy:`. It stays stdlib-only, now
  checked by import rather than by the example's go.mod.
  `examples/gpoolproxy` is reduced to its flags and signals.

- **`pkg/ha`: failover and failback decisions.** A dependency-free, stateless
  decider: quorum over all voters (proxies and an optional witness), terms so a
  stale voter cannot undo a failover, a lease with clock skew so a promotion never
  overlaps a primary that may still write, a lag limit so no replica is promoted
  silently losing writes, and failback as a switchover inside a quiet window.
  Ballots carry the moment they were cast, and one older than `BallotMaxAge`
  does not count, so a voter that stopped reporting cannot keep a stale "down"
  in the tally. It runs nothing itself; the consumer gathers ballots and acts on the decision.

- **`pooling.Core.TryAcquire`, an acquire that never waits and never dials.** It
  returns an idle connection if there is one and reports a miss otherwise. An
  event loop cannot call `Acquire`, which may block for `AcquireTimeout` or dial;
  it needs to ask, and queue the caller itself when the answer is no. A dead idle
  connection found on the way is destroyed and counted as usual, and its permit
  is returned.

- **`examples/gpoolproxy` passes replication clients through, PgBouncer-style.**
  A client connecting with `replication=database` (or a boolean) gets a server
  connection of its own in replication mode, outside the pool, held until it
  disconnects, so a CDC consumer can sit behind the proxy. Previously the
  parameter was ignored and the first walsender command failed with a syntax
  error on a pooled backend. Off by default: `-max-replication` sets how many
  are admitted, because every client shares the upstream role and each stream
  occupies a walsender. Polling with `pg_logical_slot_get_changes` already
  worked in transaction mode and now has a test.

### Changed

- **caduceus is now v0.2.0.** It adds SASLprep for SCRAM passwords, OAuth
  (`OAUTHBEARER`), GSSAPI encryption, `BASE_BACKUP`, and the rest of libpq's
  connection keywords (`hostaddr`, keepalives, `tcp_user_timeout`,
  `load_balance_hosts`, `requirepeer`, `sslcrl`, `sslcertmode`,
  `ssl_min_protocol_version` and the others), which used to reach the server
  and be refused there. Its cancel requests now go through `DialFunc`, so a
  pool dialling through a tunnel or proxy can cancel a query. Nothing in
  gpool's API changes.

- **Module path is now `github.com/gsoultan/nextar`**, because the repository
  was renamed from `gpool` to `nextar`. Every module moves with it: the core,
  `vendors/mysql`, `vendors/mysql/cdc`, `vendors/mssql`, `vendors/clickhouse`,
  `examples/gpoolproxy` and `benchmarks`. Package names do not change, so code
  still says `gpool.Pool` and `cdc.Subscriber`. Migration: replace
  `github.com/gsoultan/gpool` with `github.com/gsoultan/nextar` in imports
  and in `go.mod`, then `go mod tidy`. Versions tagged before the rename declare
  the old path and resolve only under it; the first version under the new path
  is the next tag.

- **Go 1.27.4 is now the minimum toolchain.** Every module's `go` directive
  (core, the MySQL, MySQL CDC, SQL Server and ClickHouse vendors, and the
  `gpoolproxy` example) moves from 1.26.5 to 1.27.4, and CI builds with it.
  1.26.5 carried standard-library advisories that failed `govulncheck`.
  A consumer still on Go 1.26 must upgrade before taking this release.
- Dependency minimums raised to clear reachable `govulncheck` findings:
  `golang.org/x/text` v0.44.0 (GO-2026-6629, reachable from the PostgreSQL CDC
  dial path when it ran on pgx) in the MySQL CDC and SQL Server modules; the core
  and `gpoolproxy` modules no longer require it at all, on caduceus;
  `github.com/klauspost/compress` v1.20.2 (GO-2026-6865) in MySQL CDC and
  ClickHouse; `github.com/andybalholm/brotli` v1.2.7 (GO-2026-6888) in ClickHouse.

- **`Begin` on PostgreSQL no longer makes a round trip.** `BEGIN` travels with
  the transaction's first statement, in the same write, so `Begin`, one
  statement and `Commit` take one round trip fewer, two where they took three
  once the statement is known to the connection, and a
  transaction that runs no statement sends nothing. The first statement can be
  a batch or a `CopyFrom` as well. The statement and its `BEGIN` share one
  Sync, or one query string, and nothing else is sent until the server has
  answered for both, so a statement run through a `Tx` never runs without the
  `BEGIN` in front of it having taken effect. PostgreSQL takes its snapshot at
  the first statement either way. Three things differ:
  - A dead connection is found by the first statement rather than by `Begin`.
  - `transaction_timestamp()` and `now()` are when that statement arrived.
  - A `BEGIN` the server refuses is reported by the first statement, which
    does not run. Until that transaction is settled, the `Tx` and the
    connection return the new `ErrTxNotBegun` for everything, so nothing runs
    outside the transaction the caller believes is open. `Begin` sends a plain
    `BEGIN`, which a server has little reason to refuse.

  A first statement the server cannot parse leaves the transaction open and
  failed, as it always has. Sent without arguments it shares one string with
  `BEGIN`, which the server refuses whole, so the driver sends that string
  again as its two parts: three round trips, on that error only.

  A connection released with a transaction begun and never used is unwound
  before anyone else gets it, as an open one is, and that now costs nothing.

- **With the statement cache off, a statement keeps nothing on the server and
  takes one round trip.** `StatementCacheCapacity: DisableCache`, and a
  `ResetQuery`, run every statement on the unnamed statement. It is now parsed
  in the same Sync that binds and runs it, so nothing on the server outlives a
  Sync, and a pooler in transaction mode can give each Sync whichever backend
  it likes. The connection remembers what the server said of a statement's
  parameters and columns, so a statement it has run before goes in one round
  trip where it took two, one of them to ask. `DescriptionCacheCapacity` bounds
  how many it remembers, 64 by default; `DisableCache` there asks every time.
  A statement is parsed with the parameter types it was described with, as a
  prepared statement keeps its own. Its columns are compared with the
  server's on every execution, and a result whose columns changed is read as
  the server describes it. An error that says the description no longer fits
  forgets it, and a `ResetQuery` clears it with the rest of the session.

  Until this, on the new driver, such a statement was described in one Sync
  and bound in the next. Behind PgBouncer in transaction mode the two could
  reach different backends, and the Bind ran whatever another client had
  parsed last there: of 4,800 statements from 12 clients, each running its
  own, 4,393 came back with another client's answer. The pgx driver of 1.1.0
  and before did not do this. `integration/pgbouncer_test.go` now gives every
  worker statements of its own and checks the answers.

- **A large result wakes the reader less often.** Once a result has run past
  4 MiB, on Linux over TCP, the socket's receive low-water mark is raised to
  64 KiB, so the reader is woken an eighth as often and the server no longer
  has to wake it with every buffer it sends. The mark is lowered 2 ms after
  the stream pauses, so the end of such a result, or a pause in it, arrives
  about 2 ms late, later on a machine too busy to run that timer on time. `wire.Config.NoStreamWatermark`, set in `BeforeConnect`,
  turns it off.

- **`CopyFrom` on PostgreSQL picks COPY's format from the column types.**
  When every column is a type the driver encodes in binary (the integers,
  floats, bool, text, varchar, char, bytea, uuid, date, timestamp, timestamptz,
  interval, json, jsonb) the rows are sent in COPY's binary format, which the
  server reads without parsing. A table with any other column, a `numeric` or
  an enum, is copied in text, where pgx needed a binary codec registered for
  it. A value only the server can read, such as a string for an integer
  column, is accepted too: from that row on the rows go in a text COPY that
  commits or fails with the first, so the copy is still all or nothing. A
  `CopyFrom` outside a transaction runs in one of its own. On a
  million two-column rows the wall time matches pgx's, since it is the
  server's, for less than half the client CPU. A `float64` too large for a
  `real` is refused with an overflow error rather than stored as `Infinity`.

- **The PostgreSQL driver moved to its own repository, [caduceus](https://github.com/gsoultan/caduceus).**
  `pkg/vendors/postgres/wire` and `pkg/vendors/postgres/codec` are gone; import
  `github.com/gsoultan/caduceus/wire` and `github.com/gsoultan/caduceus/codec`
  instead. That touches only code that named them: `Config.BeforeConnect` now
  takes a `*caduceus/wire.Config`, and a server error is a
  `*caduceus/wire.Error`. The pool and CDC vendors are adapters over
  `caduceus.Conn` and `caduceus/replication`. caduceus imports nothing outside
  the standard library, not even `database/sql`; gpool resolves
  `driver.Valuer` arguments such as `sql.NullString` before handing them over,
  so they keep working, and `ErrNoRows` is still `sql.ErrNoRows`. caduceus can
  also be used directly by an application that wants a single connection
  without a pool, with transactions, savepoints, batches and COPY.

- **gpool no longer depends on pgx or pglogrepl.**
  The PostgreSQL pool and CDC vendors run on gpool's own protocol
  implementation (`pkg/vendors/postgres/wire`) and type codec
  (`pkg/vendors/postgres/codec`), both standard library only, and CDC decodes
  `pgoutput` itself. The public interfaces are unchanged. Measured against pgx
  at matched pool sizes on one machine: 20–28% faster on multi-row results
  with a third of the allocations, 26% faster on a single row over one
  connection, 18% faster with more callers than connections, and 13% slower
  with exactly as many callers as connections on a four-core box. A pooled
  connection holds 11 KiB of heap against pgxpool's 82, a minimal program is
  5.3 MiB against 8.9, and CDC decodes an UPDATE in about half the time with
  under half the allocations. Details and the one loss are in the README.

  **Migration:**
  - `Config.BeforeConnect` is now `func(*wire.Config) error` (it was
    `func(*pgx.ConnConfig) error`); `RuntimeParams`, `Host`, `User`,
    `Password` and `TLSConfig` are where they were.
  - `Config.AfterConnect` is now `func(context.Context, gpool.Conn) error`.
  - A server error is `*wire.Error` instead of `*pgconn.PgError`. Classify by
    `Code` or by the `SQLState()` method, which both have.
  - `ErrNoRows` is `sql.ErrNoRows`, which `pgx.ErrNoRows` also wrapped.
  - `DescriptionCacheCapacity` is used only when no statements are kept on
    the server, and bounds what a connection remembers of them instead; see
    above. With the statement cache on it has no effect.
  - Types the codec does not know are scanned from their text form; there is
    no type registration. `Exec` of `COPY ... TO STDOUT` is refused.

- **The benchmarks are a module of their own.** pgx and pglogrepl appear only
  there, as the libraries gpool is measured against, and never reach a
  consumer's build.

- **`examples/gpoolproxy` logs in to PostgreSQL with its own code instead of
  pgx.** The proxy only ever needed a client library for the upstream login,
  after which the connection is a descriptor on the event loop. That login is
  now a few hundred lines here: TLS negotiation with libpq's `sslmode`
  meanings, the startup packet, and SCRAM-SHA-256, MD5 and cleartext
  authentication. The stripped binary went from 6.9 MB to 5.5 and an empty
  process from 8.6 MiB to 7.4; nothing third-party is linked into it.

  **Migration:** the upstream must be a `postgres://` URL. `~/.pgpass`, service
  files, `PG*` environment variables, keyword/value strings and multi-host URLs
  are no longer read. A cleartext password is refused unless the connection is
  TLS or a Unix socket, and the password is not passed through SASLprep.

- **`examples/gpoolproxy` has no PostgreSQL driver in its tests either, or in
  its `go.mod`.** pgx had stayed on as the client the tests and the benchmark
  connected with. They now use `wireClient` in `client_test.go`: the proxy's
  own login, and the extended-protocol messages written out by hand, which
  also lets a test send exactly the bytes it means to. The module requires
  nothing but the core module, has no `go.sum`, and builds and tests with an
  empty module cache and no network. `TestModuleDependsOnNoPostgreSQLDriver`
  keeps it that way, and `TestProxyServesPsql` runs `psql` as a program so that
  one client the proxy did not write still vouches for it.

  The benchmark's load generator changed with it. Six passes with the new one
  agree with the published comparison against PgBouncer, which stands.

- **`examples/gpoolproxy` is an event loop over raw sockets rather than two
  goroutines per client.** A client costs a descriptor and about a kilobyte once
  it has authenticated: its socket is registered with one shared epoll instance,
  a worker per CPU moves bytes from one socket to the other out of a buffer the
  worker owns, and a session with no backend waits in a FIFO queue that a
  releasing session hands its backend to directly.

  One worker is awake at a time unless it falls behind. The rest are parked and
  called in one by one when a worker takes a full batch of events, so a lightly
  loaded proxy is one warm thread finding several events per wake rather than
  several threads woken for one each. That alone took CPU per query at eight
  clients from 34 µs to 21.

  Measured on one 4-vCPU host against PgBouncer 1.22.0 at matched pool size:
  resident memory with 3,000 querying clients fell from 155 MiB to between 24
  and 29 (PgBouncer 21.6), an idle client from 33 KiB to 2.2 KiB (PgBouncer
  1.9), and CPU per query at 3,000 clients from 36 µs to 25.8 (PgBouncer 32.8).
  CPU per query is level with PgBouncer from 8 clients, 10 to 21% lower from
  128, and 13% higher at one. Throughput is within a tenth of PgBouncer up to 32
  clients and ahead from 128, reaching 1.5× at 3,000. It is not several times
  faster or lighter than PgBouncer and the README says why: both spend most of
  their CPU in the same six socket calls per query.

  Linux is tested. The kqueue poller compiles but has not been run, and the
  example no longer builds on Windows.

- **`ErrInTransaction` and `ErrResultChanged` on PostgreSQL.** `Begin` on a
  connection a statement has already begun a transaction on returns
  `ErrInTransaction`, where PostgreSQL would only warn and the `Tx`'s
  `Rollback` would undo what ran before it. On a connection that keeps no
  statements on the server, a column that changed type since its statement was
  described, to one that cannot be read in the format its old type was asked
  for in, is refused with `ErrResultChanged`, which says the statement ran. A
  numeric, the commonest such change, is read instead. Both were caduceus's
  own errors before, which a caller of this package had no name for.

- **PostgreSQL connections speak protocol 3.2 with PostgreSQL 18 and later.**
  3.2's cancel key is up to 256 bytes where 3.0's is 4. An older server
  answers that it speaks 3.0, and the connection carries on in 3.0. A pooler
  that refuses 3.2 outright, as PgBouncer before 1.24 does with "bad packet
  header", fails the dial with `ErrProtocolVersion`, naming
  `max_protocol_version=3.0`; the driver does not dial again, since gpool is
  what replaces such a pooler. `min_protocol_version` and `max_protocol_version` (`3.0`,
  `3.2`, `latest`) bound it, as in libpq 18. `examples/gpoolproxy` offers 3.0
  to a client asking for 3.2, as a server older than 18 does.

### Fixed

- **A quiet PostgreSQL publication pinned WAL again after two transactions
  interleaved.** pgoutput sends transactions in commit order, but each change
  keeps the LSN of its own record, so a transaction that wrote first and
  committed last arrives with positions *below* the one before it. The stream
  decided the consumer had caught up by comparing the last pushed position with
  the confirmed one, and after an interleave those never matched again: the slot
  stopped following the server's keepalives until the next published change, and
  retained every WAL segment written meanwhile. It now counts events handed to
  the consumer against events it has finished, which is correct whatever order
  the positions arrive in. Comparing against the highest pushed position instead
  was rejected: it would confirm past a lower-positioned event still inside the
  loop body, and lose that transaction on restart.

- **`examples/gpoolproxy` recorded a Parse or Close as done before the server
  ran it.** After an error the server skips every message up to the Sync, the
  proxy's injected Close and Parse among them. The proxy believed a backend held
  one client's statement when it held another client's of the same name, which
  then ran in its place, with no error; it swallowed a reply that was the
  client's own, for the injected one that never came; and a skipped Close left
  the next client preparing the name refused with 42P05. Each is now undone
  when its Sync's ReadyForQuery arrives unanswered.

- **A `Tx` kept past `Release` can no longer reach the connection.** A `Tx`
  whose connection had been released stayed live: its `Exec` ran inside
  whatever transaction the connection's next caller had open, and its `Commit`
  committed that transaction for them. A `Tx` now ends with the acquisition it
  began on, whatever state its transaction was left in, one ended in SQL with
  a `COMMIT` run as a statement included. It returns `ErrTxClosed` from then
  on and sends nothing.

  The `database/sql` vendors (MySQL, SQL Server, ClickHouse) already refused
  the statements of such a `Tx`, but its `Commit` and `Rollback` still went to
  the driver, and for a driver whose transaction is the connection itself that
  settles whatever the next caller has open. They also cleared the pool's note
  of the next caller's transaction, so one left unsettled was no longer rolled
  back on release. Both now return `ErrTxClosed` and touch nothing.

- **`CreateSlot` and `DropSlot` validate the slot name they are given.** The
  name reaches the replication command unquoted, and only `Config.SlotName`
  was checked against `slotNamePattern`; a name passed to either method went
  in as written.

- **`examples/gpoolproxy` could give a backend away between the Execute and the
  Sync of one batch.** A client that sent Parse/Bind/Execute in one write and
  Sync in the next had `pending == 0` and an idle transaction status in between,
  which is the release condition, so the Sync could land on a different backend
  from the portal it was closing. A session now holds its backend from the first
  extended-protocol message until the Sync that ends the batch.

## [1.1.0] - 2026-08-09

### Added

- **`gpool.Lifecycle`, so a pool can say why its connections are being
  replaced.** `Occupancy` says how full the pool is and `Acquisition` how hard
  callers are competing for it; neither says what is happening to what they are
  competing for. A climbing `EmptyAcquireCount` has two opposite causes — a pool
  that is too small, and a pool dialling replacements as fast as its connections
  die — and raising `MaxConns` fixes the first while making the second worse.

  Three disjoint counters: `ExpiredConnections` for reaching `MaxConnLifetime`
  or `MaxConnIdleTime`, `UnhealthyConnections` for dead, never ready, or failed
  its reset, and `EvictedConnections` for a lowered ceiling or an explicit
  `EvictIdle`. Together they are every connection closed while running.
  Connections closed by `Close` are in none of them, because shutdown is not
  churn.

  Reached by type assertion on the value `Stat()` returns, like `Resizable` on
  the pool itself, so it is additive under the v1.0 freeze rather than a change
  to an interface consumers may implement. It is counted in `pkg/pooling`, so
  every vendor has it without a line of vendor code.

  `UnhealthyConnections` counts the same events the failure-injection tests
  measure from the caller's side: four backends terminated cost four failed
  queries and are counted as four unhealthy connections.

### Fixed

- **`examples/gpoolproxy` let a client decide how much memory it spent, on both
  sides of the proxy.** Two maps keyed by client-supplied statement names grew
  without limit: a session's, holding one `Parse` message per name its client
  invented, and a pooled backend's, holding one per name *any* client had ever
  used on it. Nothing deallocates a prepared statement when a client goes away,
  and a backend outlives every client that touches it, so neither ever shrank.
  The second one is PostgreSQL's memory rather than the proxy's.

  Both are now bounded by `Config.MaxPreparedStatements`, discarding the least
  recently used at the limit. A backend's eviction also closes the statement on
  the server, so the proxy's idea of what exists and the server's stay in step,
  and the client that prepared it is unaffected — its own set still holds the
  `Parse` and replays it onto the next backend it lands on. Sixty statements
  prepared against a limit of eight leave eight in `pg_prepared_statements`.

  The default is 512 rather than PgBouncer's 200 because the limits interact: a
  client caches statement names and only Binds them afterwards, so a proxy that
  remembers fewer than the client does becomes "prepared statement does not
  exist" the first time that client moves backends. 512 is pgx's own default.

  This was the last item the proxy's README named as a gap against PgBouncer.

- **A client that connected before the proxy had opened a backend was told
  nothing about the server.** `examples/gpoolproxy` replays the server's own
  settings during client startup, captured from a real connection rather than
  invented — so until the pool had opened one there was nothing to say, and the
  first client got an empty set. pgx survives that on the extended protocol and
  refuses the simple protocol without `standard_conforming_strings`; another
  client library is entitled to do worse.

  `Serve` now opens one backend and lets it go before accepting anyone, and a
  session that still finds the set empty asks again rather than proceeding.
  Both are best effort and bounded: a proxy started before its server must still
  start, and a server unreachable then may not be later.

### Changed

- **`.junie/scripts/testdbs.sh` takes its host ports from the environment**
  (`GPOOL_POSTGRES_PORT` and one per engine). They are ports on a developer's
  machine and nothing reserves them; another project's container already holding
  one surfaced as a container that would not bind, several steps from the cause.

## [1.0.1] - 2026-08-08

### Fixed

- **`Resizable` could only ever shrink, on every vendor.** Growth is bounded by
  `MaxConnsLimit`, which the engine defaults to `MaxConns` — and no vendor
  `Config` had the field, so there was no way to declare the headroom. The error
  even said "raise the limit at construction", which was not possible. Every
  vendor config now exposes it, and the tests prove a grown pool really holds the
  extra connections rather than merely returning nil.

- **`database/sql` pools did not implement `Resizable` at all**, so runtime
  capacity control was a PostgreSQL privilege that MySQL, MariaDB, SQL Server and
  ClickHouse silently lacked. It is implemented once in `pkg/sqldriver`, so every
  one of them has it.

Both were found by writing the godoc example for `Resizable`: the example did not
compile, because the field it needed did not exist.

### Added

- **Continuous integration**, on GitHub Actions. Format and vet, unit tests with
  no database, the full integration matrix against all five engines, govulncheck,
  and — on tags only — a build from an empty module against the published version,
  which is the check that has caught three wrong `require` versions.

  The integration job brings the databases up with `.junie/scripts/testdbs.sh`,
  the same script a developer uses, rather than declaring them again in YAML.
  `services:` cannot pass arguments to a container and every engine here needs
  them. It also fails loudly if any engine never became reachable, because a test
  that skips for a missing DSN looks exactly like a test that passed.

  `testdbs.sh` now speaks Docker as well as Apple's `container`, and only forces
  an x86-64 platform for SQL Server when the host is not already x86-64 — CI
  runners are, so it runs natively there.

- **Nine godoc examples**, so pkg.go.dev shows compiling code rather than prose.

- **`errors.Is` coverage for every CDC sentinel.** `ErrPositionExpired`,
  `ErrSchemaMismatch` and `ErrCDCNotEnabled` were documented API with no test
  asserting the sentinel — one matched on the message text, which would have kept
  passing after the sentinel stopped being returned. `ErrSchemaMismatch` is
  exercised by resuming a stream across an `ALTER TABLE`, which is the situation
  it exists for.

### Added

- **Failure-injection tests.** The pool bounds connection lifetime precisely
  because servers go away, and nothing tested what happens when one does: every
  other test ran against a database that stayed up, which left the recovery path
  the least exercised code here.

  Backends are now terminated server-side, which is what a failover looks like
  from the pool's side and needs no control over the server process. Covered on
  the pgx path and on the `database/sql` path that MySQL, SQL Server and
  ClickHouse share, against PostgreSQL, MySQL and MariaDB: every connection
  killed at once, the single-connection case where the pool has nowhere to hide,
  and a database flapping under concurrent load.

  They also turned the recovery behaviour into a stated guarantee rather than an
  assumption. One query fails per connection that died, then the pool is healthy;
  a pool of four costs four failed queries. `TotalConnections` never exceeds
  `MaxConns` through any of it. Calling code should retry once on a connection
  error, and the README now says so.

  For CDC the guarantee is stronger: the stream reports the failure through
  `Err()` — `SQLSTATE 57P01` — rather than hanging, and reconnecting replays from
  the slot, so a change committed during the outage still arrives.

## [1.0.0] - 2026-08-08

The API is frozen. Everything in `pkg/gpool`, `pkg/gpool/cdc`, `pkg/pooling` and
`pkg/sqldriver` is now covered by the versioning policy above.

> **Upgrading from v0.5.0.** Nothing breaks. `Event` gained `Transaction`, which
> no consumer implements.

What the freeze rests on, since a version number is a claim and this one should
be checkable:

- **Three CDC vendors, one of which is not a log tail.** PostgreSQL and MySQL
  both follow a stream; SQL Server polls change tables the server fills on its
  own schedule. `Position`, `SubscribeFrom`, `Transaction` and the at-least-once
  contract carry across all three unchanged. Two vendors agreeing proved less
  than it looked, because the interfaces were designed while looking at exactly
  those two.
- **Five engines and a wire-protocol proxy on one pooling engine.** `pkg/pooling`
  is driven by pgx, by three `database/sql` drivers, and by a PostgreSQL proxy
  whose connection type is a socket and a transaction status rather than a
  database driver at all.
- **Every vendor exercised against a real server**, at the versions recorded in
  the README. Two of them — MariaDB and SQL Server — were documented as supported
  for weeks while never having been run, which is the reason that table now names
  versions rather than ticking boxes.


### Added

- **`Event.Transaction`** groups changes that were committed together, which is
  what a consumer replaying downstream needs in order to apply a batch atomically
  rather than a row at a time. Equal values mean one transaction and nothing else
  about the value is meaningful, so it reuses `Position` rather than inventing a
  type.

  This was deferred at v0.3.0 because PostgreSQL and MySQL disagreed about what
  identifies a transaction and the answer should not have been invented to fill a
  field. With a third vendor the shape was obvious: every source names the commit
  rather than the record — PostgreSQL in the Begin message's final LSN, MySQL in
  the position that only advances at a commit, SQL Server in the `__$start_lsn`
  its rows already share.

### Fixed

- **SQL Server `Subscribe` refused a database whose capture job had not yet
  produced anything**, reporting that CDC was not enabled when it plainly was.
  That is the normal state for the first seconds after enabling capture. An empty
  log's beginning and end are the same place, so it now starts there.

- **The goroutine soak test could fail without a leak.** It read the count after
  three identical samples, which under `-race` can lock onto a plateau that has
  not finished unwinding — reporting growth of six against a real drift of zero.
  It now takes the floor over the sampling window, which unwinding cannot lower
  and a leaked goroutine still raises.

## [0.5.0] - 2026-08-08

> **Upgrading from v0.4.0.** Nothing breaks. `Event` gained a field, which no
> consumer implements, and everything else is additive or internal. This is
> deliberately a quiet release: the versioning policy below asks for a cycle
> without a breaking change before `v1.0.0`, and this is it.

### Frozen for v1.0.0

Two design decisions have been reviewed repeatedly and are now settled, so that
`v1.0.0` does not arrive with them still open:

- **The vendor factory keeps `config any`.** A mismatched config type is a
  runtime error rather than a compile error. Making it generic would push the
  vendor's config type into every signature that touches a pool, for a mistake
  that surfaces on the first line of `main`. `database/sql` made the same
  trade.
- **PostgreSQL CDC keeps delivering values as `string`.** That is exactly how
  `pgoutput` transmits them, and the replication stream does not carry the
  destination Go type — so anything else would be this library guessing. MySQL
  and SQL Server deliver their drivers' native types for the same reason: what
  the protocol gives, unmodified. The difference is documented rather than
  smoothed over.

### Added

- **SQL Server change data capture**, in `vendors/mssql/cdc`. It reads the change
  tables `sys.sp_cdc_enable_table` populates, so `AddTables` is server-side DDL
  rather than a client-side filter and `VerifyTable` can report what the server
  is really capturing.

  It lives inside the pool vendor's module rather than its own, because unlike
  the MySQL binlog reader it needs no dependency the pool does not already have:
  one driver serves both.

  This is the third CDC vendor and the first that does not tail a log. Polling a
  table is a different shape from following a stream, and it is what established
  that `Position` generalises — an opaque marker was the right call, because
  SQL Server's is a ten-byte LSN rendered `0x0000002B00000582001C`, which fits
  neither a WAL offset nor a GTID set.

- **`Event.Timestamp`** carries the source's commit time on every change. Both
  existing vendors already reported it and both were discarding it: pgoutput
  sends it once in the Begin that opens a transaction, and every MySQL binlog
  event header is stamped. Adding a struct field breaks no consumer.

### Fixed

- **`SetMaxConns` published its two ceilings without serialising them.** The
  value `reserveSlot` checks before dialling and the permit set that bounds
  checkouts were separate writes, and `take()` reasons across both — a caller
  holding a permit implies room below the ceiling, which is why it yields and
  retries rather than dialling past it. Two callers resizing at once could leave
  the pair disagreeing permanently, at which point surplus permit holders spin
  in that retry loop against a ceiling that never admits them.

  The window is two instructions wide, and five thousand paired-resize trials
  never hit it; the defect was found by reading the invariant `take()` documents
  and checking whether anything enforced it.

## [0.4.0] - 2026-08-07

> **Upgrading from v0.3.0.** One breaking change: `gpool.Stat` gained
> `WaitingAcquires() int32`. Anything that *consumes* a `Stat` is unaffected; only
> a type implementing the interface itself needs the extra method. If you have one,
> return the number of callers currently blocked in Acquire, or 0 if you do not
> track it.

### Fixed

- **`Stat.ActiveConnections()` could read high.** It was derived as
  `total - idle`, two counters sampled independently, so a connection created by
  the background warm-up but not yet visible in a shard counted as active. Anything
  ranking pools by load multiplies by that number. It is now an exact count of
  checked-out connections.

- **MariaDB was a registered vendor that had never been run.** Both the pool and
  the CDC suites read `MYSQL_DSN` and used the MySQL flavour, so every MariaDB
  path — its GTID syntax, `gtid_binlog_pos` rather than `gtid_executed`, its own
  binlog event type — was unexecuted while the vendor was documented as supported.
  Both suites now fan out across `MYSQL_DSN` and `MARIADB_DSN` as named subtests,
  so a MariaDB-only failure is reported rather than hidden behind a passing MySQL
  run.

- **SQL Server had never been run either**, because its image is amd64-only and
  the previous container runtime segfaulted emulating it. It now passes under
  Apple's `container`, which does run it.

### Added

- **Runtime capacity control — `gpool.Resizable`.** `SetMaxConns` moves a pool's
  ceiling while it is running, and `EvictIdle` discards every idle connection.
  Both are optional capabilities reached by type assertion, like `BulkCopier` and
  `Notifier`, and both are implemented once in `pkg/pooling` so every vendor gets
  them.

  `SetMaxConns` never blocks. Growing hands out permits immediately; shrinking
  reclaims what is free and records the rest as debt that the next releases pay,
  because waiting for a checked-out connection would make a resize block on user
  code. Surplus connections are closed as they come back rather than pooled, so
  the ceiling bounds connections to the database and not merely concurrent
  checkouts.

  Growth requires `Config.MaxConnsLimit`, declared at construction and defaulting
  to `MaxConns`. A pool that can silently grow is a pool that can exhaust the
  database, so the headroom is the operator's decision. Reserving it is free: the
  permit set is a `struct{}` channel, whose element has no backing array at any
  capacity.

  `EvictIdle` exists because "the connections I hold are no longer the right ones"
  is a state only the caller knows — a backend that changed role, a rotated
  credential, a failover that kept the address. Closing and rebuilding the pool
  discards connections that are still fine.

- **`Stat.WaitingAcquires()`**, the number of callers parked for a connection at
  this instant. It is the one gauge among the acquisition counters and answers what
  none of the cumulative ones can: `EmptyAcquireCount` says the pool has been short
  at some point since start-up, not that it is short now.

- **`.junie/scripts/testdbs.sh`** brings up PostgreSQL, MySQL, MariaDB, ClickHouse
  and SQL Server with the settings the tests actually need — `wal_level=logical`,
  row-format binary logging — and prints the DSNs. Integration tests that are
  awkward to run are integration tests that do not get run, which is how two
  vendors stayed unverified.

## [0.3.0] - 2026-08-06

> **Upgrading from v0.2.0.** Two breaking changes, both in `pkg/gpool/cdc`, and
> both mechanical: `Event.LSN uint64` became `Event.Position` (a `cdc.Position`
> string), and `cdc.ReplicationManager` left `cdc.Subscriber` — reach it with a
> type assertion. Nothing in `pkg/gpool`, `pkg/pooling` or `pkg/sqldriver`
> changed, so a consumer that does not use CDC can upgrade without edits.


### Added

- **MySQL and MariaDB change data capture**, over the binary log, in
  `vendors/mysql/cdc`. GTID positions where the source has GTIDs enabled and
  binlog file offsets where it does not; column names from the log itself under
  `binlog_row_metadata=FULL` and from `information_schema` otherwise, with a
  count mismatch reported rather than guessed at.

  A module of its own, nested inside the pool vendor, because the binlog reader
  pulls in the TiDB parser and thirty-odd other modules — the pool vendor stays
  at 11 while the CDC one resolves 47.

- **`Stream.SubscribeFrom`**, which resumes from a position the consumer
  recorded. This is what makes CDC possible at all against a source that keeps no
  per-consumer state: PostgreSQL remembers where a subscriber got to, MySQL
  remembers nothing, and without a caller-supplied position `Subscribe` on MySQL
  can only ever mean "from now on".

- **`examples/gpoolproxy`, a PostgreSQL pooler built on the engine.** An in-process
  pool cannot bound connections across applications — forty services holding
  twenty-five each still open a thousand, and none of them can see the others.
  Closing that gap needs a process rather than a library, so it is an example in
  its own module rather than anything a consumer of gpool downloads.

  It is also the strongest evidence that `pkg/pooling` is not shaped around pgx:
  the proxy drives `Core` with a connection type that is not a database driver at
  all, just a socket and a transaction status, and the whole vendor half is five
  methods. Twelve independent client pools with five connections each are held to
  four PostgreSQL backends.

  Measured against PgBouncer 1.25.2 in transaction mode, both pooling 16 server
  connections and accepting 3,000 clients, medians of three interleaved runs:
  PgBouncer is ahead to about thirty clients and behind past it — 31,046 against
  58,532 queries per second at 128 clients, 26,973 against 50,742 at 3,000, where
  a direct connection cannot reach at all. The cause is structural rather than
  incidental: PgBouncer runs one thread, so one core is its ceiling on any
  hardware, while the proxy was measured at 140% of a core under the same load.

  PgBouncer is otherwise the more efficient of the two by a wide margin — roughly
  half the CPU per query (14.8 µs against 27.6 µs) and a sixth of the memory per
  client (6 KiB against 37 KiB). A memory-bound deployment should prefer it on
  these numbers.

- **Four new databases**, each as its own Go module so a consumer downloads only
  the drivers it uses. The core resolves 20 modules; ClickHouse alone brings 89.
  - `vendors/mysql` — MySQL and MariaDB. MariaDB speaks the MySQL wire protocol,
    so one implementation registers under both names.
  - `vendors/mssql` — SQL Server.
  - `vendors/clickhouse` — ClickHouse. Transactions are not generally available
    there; the server's refusal is reported rather than hidden, and the connection
    stays usable afterwards.
- **`pkg/sqldriver`, shared pooling for any `database/sql` driver.** Connections
  are pooled at the `driver.Conn` level rather than by wrapping `*sql.DB`;
  wrapping would mean `database/sql` does the pooling and none of gpool's
  guarantees would apply. Depends only on the standard library, so a vendor module
  adds its own driver and nothing else to a consumer's graph. This is what makes
  each `database/sql` vendor about a hundred lines.
- **`pkg/pooling`, the vendor-agnostic pooling engine.** Capacity, lock-striped
  idle buckets, the reaper, lifecycle, and statistics now live in one generic
  `Core[C]`, parameterised by a `Driver[C]` adapter. A vendor supplies only what is
  genuinely vendor-specific: how to dial, how to tell a connection is dead, and how
  to return one to a clean state. Generic over the driver's own connection type
  rather than an interface, so nothing on the acquire path pays for dynamic
  dispatch.

### Fixed

- **Values from drivers outside `database/sql`'s documented type set were
  rejected.** `driver.Value` is an `any`, and a driver with a richer type system
  returns its own native types: ClickHouse hands back `uint8` for a boolean-ish
  column and `uint64` for an unsigned integer, so even `SELECT 1` failed to scan.
  Numeric conversion now falls back to reflection over the kind, as
  `database/sql` does, and unsigned destinations keep the full range rather than
  being truncated through `int64`.
- **`MaxConns` did not bound the number of connections, only concurrent
  checkouts.** Holding a permit before dialling is not sufficient: a permit
  released by one caller creates no ordering with respect to a *different*
  caller's freshly pooled connection, so a caller could hold a permit, fail to see
  an idle connection that already existed, and dial a surplus one. Observed as a
  pool with `MaxConns: 4` holding five connections with one sitting idle, unseen.
  Dialling now reserves a slot in the total count, making the ceiling exact.
  Present in v0.1.0.

### Changed

- **`Event.LSN uint64` is now `Event.Position`**, an opaque vendor-defined marker.
  A WAL offset is the only change log position that fits in a number: MySQL's is
  a set of UUID ranges or a file and offset, MongoDB's is a token, SQL Server's is
  sixteen bytes. PostgreSQL renders its LSN in the same `0/1A2B3C4D` notation
  psql uses, so a recorded position can still be compared against the server by
  hand.

  The contract is also now stated: resuming from a position starts at or before
  the change it came from, never after it. A resumed stream may repeat but does
  not skip. This was always true — the PostgreSQL integration test shows the last
  event replaying — it just was not written down.

- **`cdc.ReplicationManager` is no longer part of `cdc.Subscriber`.** Slots and
  publications are PostgreSQL's model, and a vendor without them would have had to
  implement four methods that only return errors, turning a compile-time mismatch
  into a runtime one. It is an optional capability now, reached by type assertion
  like `BulkCopier` and `Notifier`. PostgreSQL still implements it, with a
  compile-time proof so the capability cannot be dropped silently.

- **`SubscribeFrom` on PostgreSQL refuses a position behind the slot's confirmed
  position**, with `ErrPositionBehindSlot`. The server accepts such a request and
  silently begins at `confirmed_flush_lsn` instead, so a consumer resuming from
  older bookkeeping would receive a stream missing everything in between, with
  nothing to distinguish it from a complete one.

- **`NewSubscriber` distinguishes a vendor with no CDC from one that was never
  imported**, with `ErrNoCDCSupport`. Advising an import that cannot help sends
  the caller after a bug that is not there.

- **PostgreSQL now runs on the shared pooling engine.** It had its own copy of
  capacity, sharding, the reaper, the clock and the statistics — around 1,270
  lines that had already required the same `MaxConns` ceiling bug to be fixed
  twice. What remains in the vendor is what is genuinely PostgreSQL-specific:
  dialling pgx, judging a connection without I/O, and cleaning one up.

  Retargeting is performance-neutral, but only after two costs the benchmarks
  exposed. The engine was building a deadline context on every release to bound
  cleanup — four allocations and a runtime timer, which took the acquire path from
  198 to 889 ns/op; `Driver.NeedsCleanup` now lets a connection with nothing on it
  skip it. And `Handle` is returned by value so a vendor stores it inline and pays
  one allocation for the pair rather than two. Final: 200-217 ns/op against 198.3
  before, one allocation either way.
- **PostgreSQL is no longer the only vendor**, which resolves the corresponding
  entry under v0.1.0's known limitations. The abstraction has now been proven
  against three further engines, including one — ClickHouse — that is not
  transactional.
- **Cut the acquire path by a third** — 293.9 to 198.3 ns/op — by caching the
  clock. Three `time.Now()` calls per acquire/release cycle measured at roughly a
  quarter of the whole path, for values only ever compared against multi-second
  bounds. `MaxConnIdleTime` and `MaxConnLifetime` are now judged against a reading
  at most 100ms stale, so sub-second bounds are imprecise.

## [0.1.0] - 2026-08-05

First tagged release. The library is usable and tested against PostgreSQL 17, but
the API is not frozen — see the versioning policy above.

### Added

- **Connection pool** for PostgreSQL over `pgx/v5`, with lock-striped idle buckets,
  a background reaper honouring `MinConns` / `MaxConnIdleTime` / `MaxConnLifetime`,
  and a bounded, idempotent `Close`.
- **Change Data Capture** over logical replication (`pgoutput`), with an iterator
  API, at-least-once delivery, dynamic table management, and explicit slot and
  publication lifecycle control.
- **Multiple databases**: `Engine` holds a named registry of pools and subscribers.
  Nothing is shared between them, so a saturated or failing database cannot starve
  another. `AddPool`, `Pool(name)`, `RemovePool`, `Pools`.
- **Optional capabilities**, exposed as separate interfaces reached by type
  assertion so `Pool` and `Conn` stay small:
  - `BulkCopier` — COPY-protocol bulk load, on `Pool` and `Conn`.
  - `Batcher` — pipelined statements, on `Conn`.
  - `Notifier` — LISTEN/NOTIFY, on `Conn`.
- **Statistics** for pool sizing: `Stat` composes `Occupancy` (total, idle, active,
  max) and `Acquisition` (acquire count, wait duration, empty and cancelled acquire
  counts). Lock-free; only waits are timed.
- **Configuration** for connection lifetime, health-check period, connect and
  cleanup timeouts, per-connection cache capacity, and `BeforeConnect`/`AfterConnect`
  hooks.
- **Tests**: 136 tests and benchmarks — unit tests needing no database, integration
  tests against a real server, soak tests, and comparative benchmarks against
  `pgxpool`, `database/sql` and PgBouncer.

### Fixed

Findings from a full audit of the pre-release code. Each is covered by a regression
test whose comment records the original failure mode.

- **Panics on the two most common Go idioms.** `defer tx.Rollback()` alongside
  `tx.Commit()`, and `defer rows.Close()` alongside `range rows.All()`, both
  dereferenced a nil driver handle. Every teardown method is now idempotent.
- **Object-pool aliasing.** Objects whose lifetime user code controls were recycled
  through `sync.Pool`, so a second release could hand a live resource to another
  goroutine. They are now allocated per use.
- **Connections returned mid-transaction.** A caller that released without
  committing leaked its transaction — locks, snapshot, and, after a failed
  statement, a session rejecting everything with `SQLSTATE 25P02`. The release gate
  now rolls back rather than leaking onward, and clears an active `LISTEN`.
- **A released-but-unscanned row left the connection `conn busy`.** `Row` now wraps
  the full result set so it can be closed without being read.
- **`ResetQuery: "DISCARD ALL"` broke the pool** by invalidating pgx's statement
  cache, failing with `SQLSTATE 26000`. It now selects a compatible execution mode.
- **CDC ran table management on the streaming connection**, corrupting the
  replication protocol. Control and replication connections are now separate.
- **CDC discarded its backlog on reconnect** by starting from the server's WAL head
  instead of the slot's confirmed position.
- **An idle publication pinned WAL until the primary's disk filled**, because the
  confirmed position only advanced on a row change. Idle keepalives now carry it
  forward.
- **A slow consumer killed the replication stream** by starving keepalives.
- **Event maps were recycled under the consumer**, silently emptying any event kept
  past one loop iteration.
- **Unchanged TOASTed columns were reported as SQL NULL**, which would blank them on
  replay. They are now omitted.
- **Schema-qualified table names were quoted as one identifier**, addressing a table
  literally named `public.users`.
- **Catalog errors were classified by English message text**, which fails on a
  server with a non-English `lc_messages`. Now by SQLSTATE.
- **`MaxConns: 0` blocked forever** with no error. Config is validated and defaulted.
- **Dead, expired, and reset-failed connections were recycled**, and `Close` neither
  stopped new acquisitions nor drained in flight.

### Changed

- **Halved acquisition latency and removed its allocations** by replacing the
  counting semaphore with a token channel: ~1134 → ~574 ns/op and 4 → 1 allocs/op
  at 5000 concurrent callers, with mutex time falling from 23% to 3%.
- **Cut per-connection memory by roughly 60%** — ~71 → ~28 KiB — by bounding the two
  per-connection caches pgx preallocates at 512. They were 57% of the pool's heap.
- **Removed `golang.org/x/sync`.** The only dependencies are `pgx/v5` and
  `pglogrepl`.
- **Moved the public API out of `internal/`.** Nothing outside the module could
  import the vendor packages or their `Config` types, so the documented usage could
  not compile and vendor self-registration could never run.
- **Module path is now `github.com/gsoultan/gpool`**, matching the repository.
- **`go.sum` is no longer git-ignored**, which had left the repository unbuildable
  from a fresh clone.

### Removed

- **The CLI proxy, the YAML configuration, the logger, and the Prometheus
  exporter.** gpool is a library: no binary, no config file, no process-global
  state. The proxy was also non-functional — `pgproto3.Backend.Send` only buffers
  and `Flush` was never called, so no byte ever reached a client; it additionally
  had no authentication.

### Known limitations

- CDC values are delivered as `string`, exactly as `pgoutput` transmits them. The
  replication stream does not carry the destination Go type, so decoding is left to
  the consumer.
- The vendor factory takes `config any`, so a mismatched config type is a runtime
  error rather than a compile error. This mirrors `database/sql`.
- PostgreSQL is the only vendor. The abstraction has not yet been proven against a
  second one.

[Unreleased]: https://github.com/gsoultan/nextar/compare/v1.2.0...HEAD
[1.2.0]: https://github.com/gsoultan/nextar/compare/v1.1.1...v1.2.0
[1.1.0]: https://github.com/gsoultan/nextar/compare/v1.0.1...v1.1.0
[1.0.1]: https://github.com/gsoultan/nextar/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/gsoultan/nextar/compare/v0.5.0...v1.0.0
[0.5.0]: https://github.com/gsoultan/nextar/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/gsoultan/nextar/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/gsoultan/nextar/compare/v0.1.0...v0.3.0
[0.1.0]: https://github.com/gsoultan/nextar/releases/tag/v0.1.0
