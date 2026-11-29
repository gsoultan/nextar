# pkg/ha: failover decisions

Stateless decider, no I/O, no goroutines, no clock (callers pass `now`). The
consumer (Argus's argus-dbproxy and argus-control) gathers `Ballot`s and acts.

- Majority is of `Cluster.Voters`, never of ballots received.
- Only ballots in `Cluster.Term` from listed voters, cast within `BallotMaxAge`
  (default 3 x `FailoverAfter`), count; the latest `At` per voter wins. Unstamped
  ballots never count: callers must set `At`.
- `Wait` while the old primary's lease may be valid (`Until + ClockSkew`) unless a
  ballot says `Fenced`. Never weaken this: it is the two-primaries guard.
- Candidate order: highest reported position, then `Priority`, then ID (every
  decider must agree). Negative priority is never auto-promoted.
- `Refuse` when the best candidate is more than `MaxLagBytes` behind `PrimaryLSN`.
- Failback (`DecideFailback`) is always a `Switchover`, needs every voter to reach
  both nodes, the preferred one caught up, and the quiet `Window`.
