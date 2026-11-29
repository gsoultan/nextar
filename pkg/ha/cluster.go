package ha

// Cluster is what the decider knows about the cluster between ballots.
type Cluster struct {
	// Members are the database nodes.
	Members []Member
	// Voters names every voter, including the witness. A majority of this
	// list, not of the ballots that arrived, is what a decision needs: a
	// voter that says nothing counts against.
	Voters []string
	// Primary is the current primary's member ID.
	Primary string
	// Term is the current term.
	Term uint64
	// Lease is the primary's lease.
	Lease Lease
	// PrimaryLSN is the last position the primary was known to have
	// written, which bounds how much a promotion may lose.
	PrimaryLSN uint64
}

// Member returns the member called id.
func (c Cluster) Member(id string) (Member, bool) {
	for _, m := range c.Members {
		if m.ID == id {
			return m, true
		}
	}
	return Member{}, false
}

func (c Cluster) isVoter(id string) bool {
	for _, v := range c.Voters {
		if v == id {
			return true
		}
	}
	return false
}
