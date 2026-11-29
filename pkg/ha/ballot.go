package ha

import "time"

// Ballot is what one voter sees at one moment.
type Ballot struct {
	// Voter names who cast it: a proxy, or the witness.
	Voter string
	// Term is the term the voter believes is current.
	Term uint64
	// At is when the voter cast it. A ballot older than Config.BallotMaxAge,
	// or one that does not say when it was cast, is not counted: a voter
	// that has gone quiet must not keep voting with what it saw last.
	At time.Time
	// PrimaryReachable is whether the voter could reach the current
	// primary on its last attempt.
	PrimaryReachable bool
	// DownSince is when the voter first failed to reach the primary, in
	// this run of failures. Zero while it is reachable.
	DownSince time.Time
	// Replicas is how far each replica the voter can reach has received,
	// as a WAL position (or the engine's equivalent). A replica the voter
	// cannot reach is absent.
	Replicas map[string]uint64
	// Fenced is set when the voter has confirmed that the old primary of
	// this term no longer accepts writes (it was stopped, demoted, or cut
	// off at the proxy and the node itself confirmed it).
	Fenced bool
}
