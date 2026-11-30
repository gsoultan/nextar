package ha

// Action is what a Decision asks the caller to do.
type Action int

const (
	// Stay: the primary is fine, or there is not yet enough to act on.
	Stay Action = iota
	// Wait: a failover is warranted but not yet safe; decide again soon.
	Wait
	// Promote: fence Fence, then promote Candidate in Term.
	Promote
	// Refuse: a failover is warranted but no member may be promoted
	// automatically; a person has to decide.
	Refuse
	// Switchover: move the primary to Candidate in a controlled handover
	// (the old primary stops writes, the candidate catches up, then is
	// promoted). Used for failback.
	Switchover
)

func (a Action) String() string {
	switch a {
	case Stay:
		return "stay"
	case Wait:
		return "wait"
	case Promote:
		return "promote"
	case Refuse:
		return "refuse"
	case Switchover:
		return "switchover"
	}
	return "unknown"
}

// Decision is the outcome of Decide or DecideFailback.
type Decision struct {
	Action Action
	// Candidate is the member to promote or switch to.
	Candidate string
	// Fence is the member that must stop taking writes first.
	Fence string
	// Term is the term the new primary takes.
	Term uint64
	// LostBytes is how far the candidate is behind the old primary's last
	// known position: what a promotion may lose. Zero for a switchover.
	LostBytes uint64
	// Reason says why, in words a person can act on.
	Reason string
}
