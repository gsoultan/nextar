# Architecture

Interfaces in `pkg/gpool` + `pkg/gpool/cdc`. Implementations in
`pkg/vendors/<vendor>/`. Nothing public under `internal/` — that made the library
unimportable and is the reason the tree was restructured.

## Packages

- `pkg/gpool` — `Pool`, `Conn`, `Tx`, `Rows`, `Row`, `Result`, `Stat`, `Field`,
  `Engine`, vendor registry, sentinel errors.
  `Engine` holds named registries of both pools and subscribers. Several databases
  means one pool per database (`AddPool`/`Pool(name)`/`RemovePool`/`Pools`) sharing
  nothing — separate capacity is what stops one saturated backend starving the rest.
  `Pool()` and `Subscriber()` with no argument resolve `DefaultPool`/`DefaultSubscriber`,
  so single-database callers are unaffected.
- `pkg/gpool/cdc` — `Subscriber` composed from `Stream` + `TableManager` +
  `ReplicationManager` + `Close`. Also `EventStream`, `Event`, `Op`.
- `github.com/gsoultan/caduceus` — the PostgreSQL driver, its own repository and
  module, stdlib only (no database/sql, pgx or pglogrepl). `wire` is the protocol
  (connect, TLS, SCRAM/MD5, guard: context → deadline + CancelRequest, CopyBoth);
  `codec` converts types (binary results where known, parameters for the
  server-described OID); `caduceus.Conn` runs queries, batches, COPY and
  transactions with an LRU statement cache; `replication` decodes pgoutput.
- `pkg/vendors/postgres/pool` — adapter: `session` wraps `*caduceus.Conn` and its
  `*wire.Conn`; `bindable` resolves `driver.Valuer` args, which caduceus does not
  know, before they are bound.
- `pkg/vendors/postgres/cdc` — logical replication: the stream loop, slot and
  publication DDL, positions; `replication.Decoder` does the decoding.
- `vendors/mssql/cdc` — SQL Server change tables, a package *inside* the pool
  vendor's module because it needs no dependency the pool lacks. The third CDC
  vendor and the first that polls rather than tails. See `mem:cdc_mssql`.
- `vendors/mysql/cdc` — binary log, its own module nested in the pool vendor
  (11 modules against 47). The second CDC vendor, and therefore the thing that
  proved `pkg/gpool/cdc` was not PostgreSQL-shaped. See `mem:cdc_mysql`.
- `integration/` — real-server tests. `benchmarks/` — comparative benchmarks.
- `pkg/pgproxy` — a PostgreSQL pooler as a library, on `pkg/pooling`,
  stdlib-only (checked by import). The one thing an in-process pool cannot do
  is bound connections across applications; that needs a process, which the
  consumer owns. `examples/gpoolproxy` (own module) is the flags-and-signals
  command around it. Also the generality proof for the engine — it drives `Core`
  with a socket rather than a database driver. See `mem:proxy`.

## Conventions

- One struct or one interface per file. Filename must not restate the folder.
  Symbol must not restate the package.
- ISP: interfaces ≤7 methods, cohesive; assemble the full surface by composition.
- Compile-time proofs at the top of each impl file:
  `var _ gpool.Pool = (*Postgres)(nil)`.
- Vendors self-register from `init()`, database/sql style. Importing the vendor
  package is the *only* thing that makes `gpool.Postgres` resolvable — the factory
  error says so explicitly because a missing import is the usual cause.
- Registry is `sync.RWMutex`-guarded; `RegisterPool`/`RegisterSubscriber` return
  errors and are discarded in `init()` (unreachable there, and panicking at program
  start is worse).
- Adding a vendor must need zero edits to `pkg/gpool`.

The core module requires only caduceus, which requires nothing. pgx and pglogrepl
survive only in `benchmarks/`, its own module, and in caduceus's `benchmarks/`.
`golang.org/x/sync` was dropped when the semaphore gave way to a token channel
(`mem:scale`). Adding one back needs justification.
