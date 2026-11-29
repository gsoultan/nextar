// Package ha decides failover and failback for a replicated database cluster.
//
// It is the decision only. It opens no connection, runs no goroutine, keeps
// no clock and holds no state between calls: the caller (a proxy, an agent,
// a control plane) gathers what each voter sees, passes it in, and acts on
// the Decision that comes back. That keeps the rules testable as a table and
// the same everywhere they run.
//
// # The two dangers
//
// A failover has to avoid two failures that pull in opposite directions:
//
//   - Two primaries. If the old primary is only cut off from some voters, it
//     keeps taking writes while a replica is promoted, and the two histories
//     cannot be merged. Prevented by quorum and by the lease: a promotion
//     needs a majority of all voters, and is never decided while the old
//     primary's lease could still be valid, unless the old primary has been
//     fenced and the fence confirmed.
//   - Lost writes. A replica that is behind loses what it had not received.
//     Prevented by refusing a candidate more than MaxLagBytes behind the last
//     position the primary was known to have, and by preferring the most
//     advanced replica.
//
// # Voters
//
// Every proxy in front of the cluster votes, and so may a witness that runs
// no database (in Argus, argus-control), which is what lets a two-node
// cluster survive one node: two data nodes and a witness are three voters.
// A voter's Ballot says whether it can reach the primary, how far each
// replica it can reach has got, and when it was cast: a ballot older than
// Config.BallotMaxAge does not count, so a voter that goes quiet stops
// voting.
//
// # Terms
//
// Each promotion starts a new term. A ballot names the term it was cast in;
// ballots from an older term are ignored, so a voter that was partitioned
// through a failover cannot vote the old primary back. The new primary is
// told its term, and anything that writes through a proxy carries it, so a
// fenced node that wakes up with an older term is refused.
package ha
