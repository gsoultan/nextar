# CDC internals

Three vendors now: `pkg/vendors/postgres/cdc` (pgoutput, proto_version 1),
`vendors/mysql/cdc` (binary log), and `vendors/mssql/cdc` (change tables). See
`mem:cdc_mysql` and `mem:cdc_mssql`.

The third one is the one that mattered for the abstraction: PostgreSQL and MySQL
both tail a log, so agreeing proved less than it looked. SQL Server polls a table
the server fills on its own schedule, and `Position`, `SubscribeFrom` and the
at-least-once contract all held without change — which is the evidence they are
not shaped around log tailing.

## The shared surface, and what is deliberately not in it

`cdc.Subscriber` is `Stream` + `TableManager` + `Close`. **`ReplicationManager`
is optional**, reached by type assertion like `BulkCopier`/`Batcher`/`Notifier`.
Slots and publications are PostgreSQL's model; MySQL has no server-side
subscription object at all, so a mandatory interface would have forced four
methods that only return errors — a compile-time mismatch turned into a runtime
one. PostgreSQL carries `var _ cdc.ReplicationManager = (*Postgres)(nil)`
explicitly, because with it off `Subscriber` nothing else would catch dropping it.

**`Event.Transaction`** groups changes committed together — equal values, one
transaction, nothing else meaningful. It reuses `Position` rather than inventing a
type. Deferred at v0.3.0 because two vendors disagreed about transaction identity;
the third made it obvious, because every source names the *commit* rather than the
record: PostgreSQL the Begin message's FinalLSN, MySQL the position that only
advances at commit, SQL Server the `__$start_lsn` its rows already share. On MySQL
and SQL Server it therefore equals `Position`; on PostgreSQL it does not, because
there `Position` is the commit *before* the transaction (the commit's own end on
its last change).

**`Event.Timestamp`** is the source's commit time, the same on every change from
one transaction. PostgreSQL takes it from the Begin message, MySQL and SQL Server
from the event and the LSN-to-time mapping. Resolution differs by vendor, so
equal timestamps do not mean simultaneous.

**`Event.Position` is an opaque `cdc.Position` string, not a number.** A WAL
offset is the only change log position that fits in a uint64; MySQL's is a set of
UUID ranges or a file and offset, MongoDB's a token, SQL Server's sixteen bytes.
PostgreSQL formats its own as `0/1A2B3C4D` — the same text psql shows — and keeps
the numeric LSN internally for confirm arithmetic (`pendingEvent` carries both,
so the reader never parses back text it just formatted).

**PostgreSQL confirms only commit ends.** A change's own record position is never
safe to confirm: pgoutput sends transactions in commit order, and the server
skips on restart every transaction whose commit lies before `confirmed_flush_lsn`.
The reader holds back each transaction's last change until its Commit and sends
it with `lsn` = the Commit's `TransactionEndLSN` (which equals that XLogData's
start); every other change has `lsn` 0. An empty transaction confirms at once if
drained, else via a `marker` pendingEvent `All()` does not yield. `Position` is
the previous commit's end (the stream's start, or the slot's confirmed position,
before the first commit), and the commit's own end on a transaction's last change.
The old `record.End()` (start + decoded length) lost transactions on restart:
`TestCDCRestartDeliversATransactionThatCommittedAfterTheConfirmedOne`.

**The resume contract:** resuming starts *at or before* the change a position came
from, never after. A resumed stream may repeat, never skips. Proven both ways —
PostgreSQL and MySQL both replay the whole transaction — so a
consumer needing exactly-once needs its own idempotency.

**`Stream.SubscribeFrom(ctx, Position)`** exists because PostgreSQL remembers
where a subscriber got to and MySQL remembers nothing. Without it, MySQL CDC
could only mean "from now on".

**`ErrNoCDCSupport`** distinguishes a vendor with a pool but no CDC from one never
imported. The old message told a MySQL caller to import a package that would
never have helped.

## PostgreSQL: SubscribeFrom cannot rewind behind the slot

The server accepts a start LSN below `confirmed_flush_lsn` and silently begins at
the confirmed position instead — a stream with a hole in it, indistinguishable
from a complete one, and the WAL behind that point may already be recycled.
`checkResumable` reads `pg_replication_slots.confirmed_flush_lsn` and returns
`ErrPositionBehindSlot` rather than letting that happen. One extra round trip,
only on the SubscribeFrom path.

Found by an integration test asserting the wrong thing: resuming from event 2 of
4 delivered only `r4`, because the first stream had already confirmed past it.

## Two connection kinds, never shared

- **Control** — ordinary `wire.Conn`, lazily opened, guarded by `p.mu` for the
  whole operation. Publication DDL and `pg_publication_tables` queries.
- **Replication** — `replication=database`. Short-lived for slot commands; one
  long-lived instance owned exclusively by the stream.

They cannot be shared. After `START_REPLICATION` the walsender is in CopyBoth where
an ordinary query is protocol-illegal, and `wire.Conn` is not concurrency-safe anyway.
Running table management against the streaming connection corrupts the protocol.
Slot names must be validated (`replication.ValidSlotName` from caduceus, through
`validateSlotName`, which wraps it as `ErrInvalidConfig`, in config validation and in
`CreateSlot`/`DropSlot`) because the replication grammar takes them unquoted. The
walsender commands themselves come from caduceus `replication`; gpool keeps no copy.

## Decoding

`pgoutput.go` reads protocol version 1 straight from the CopyData payload with a
`reader` that records the first short read as `errMalformed` and returns zeros
after, so a message is read whole and checked once. Tuples decode directly into
the event's maps; nothing intermediate. Fuzzed by `FuzzDecodeRecord`: the bytes come
from the network and a panic in `run` would take the consumer's process down.
`receive` sets a read deadline of one standby interval per read; a timeout leaves
the connection intact. `Close` interrupts by moving only the *read* deadline into
the past, so the final status update can still be written.

## Stream topology

One goroutine (`run`) owns the connection for the stream's life: reads WAL, decodes,
and sends *every* standby status update. Delivery is decoupled by a buffered channel
(`Config.Buffer`).

`emit` selects on `events <- ev`, the keepalive ticker, and ctx. That is what keeps
keepalives flowing while blocked on a slow consumer — otherwise the server drops the
connection on `wal_sender_timeout` (default 60s).

`run` defer order is load-bearing: `close(events)` → `sendFinalStatus` →
`close(done)`. `Close` cancels, waits on `done`, *then* closes the connection, so the
connection is never touched from two goroutines.

## Position tracking

Two monotonic positions, advanced via `advance()` (CAS loop):

- `received` — highest LSN off the wire (XLogData start and keepalive `ServerWALEnd`).
- `flushed` — what the consumer finished. Set by `All()` *after* `yield` returns.
  This is `confirmed_flush_lsn`, i.e. what releases WAL. At-least-once delivery.

Two event counters, `pushed` (incremented by `emit` **before** the channel send) and
`acked` (incremented by `All()` after advancing `flushed`).

`catchUp(serverEnd)` advances `flushed` to the server's WAL end only when
`len(events)==0 && acked==pushed` and no transaction is arriving (`inTx`, or a
change held for its Commit): mid-transaction the server's end is past the commit. Without it the position only ever moves on a
row change, so a quiet publication pins every WAL segment written since the last
event and eventually fills the primary's disk.

Drained is decided by **counting, never by comparing positions**. pgoutput sends
transactions in commit order but each change keeps its own record's LSN, so
interleaved transactions arrive with positions going backwards. Comparing the last
pushed LSN with `flushed` latched forever after one interleave (slot pinned again);
comparing the *highest* pushed LSN would confirm past a lower-positioned event still
in the consumer's loop body (data loss on restart).

Start LSN `0` = resume from the slot's `confirmed_flush_lsn`. Using
`IDENTIFY_SYSTEM`'s `XLogPos` instead silently discards everything the slot retained
while disconnected — which is the entire reason the slot exists.

## Decoding

Maps allocated per tuple, sized to the column count, owned by the consumer.
Values are `string` — pgoutput text format; the stream does not carry the
destination Go type.

TupleDataColumn markers: `'n'` NULL → present key, nil value. `'t'` text → decoded.
`'u'` unchanged TOAST → **key omitted**. Conflating `'u'` with `'n'` blanks the
column in any consumer replaying the event.

## Table management

Local `config.Tables` is updated only *after* the server accepts the change, so
`IsTracking` never reports a table the publication lacks. Already-tracked adds and
untracked removes are skipped — `ALTER PUBLICATION ADD TABLE` errors on duplicates.

`quoteQualifiedName` splits on the first `.` and quotes each part. Quoting
`public.users` whole names a table literally called `public.users`.
