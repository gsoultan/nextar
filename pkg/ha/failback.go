package ha

import (
	"fmt"
	"time"
)

// DecideFailback says whether to move the primary back to the preferred
// member: only when it is not the primary, every voter in the current term
// reaches it, it has caught up to within FailbackLagBytes of the primary,
// and now is inside the quiet window. It is always a switchover (the
// primary stops writes and the preferred member catches up first), never a
// promotion over a running primary, so nothing is lost.
func DecideFailback(c Cluster, ballots []Ballot, cfg Config, quiet Window, now time.Time) Decision {
	cfg = cfg.WithDefaults()
	var pref Member
	for _, m := range c.Members {
		if m.Preferred {
			pref = m
			break
		}
	}
	switch {
	case pref.ID == "":
		return Decision{Action: Stay, Reason: "no member is preferred"}
	case pref.ID == c.Primary:
		return Decision{Action: Stay, Reason: pref.ID + " is already the primary"}
	}
	current := latestPerVoter(c, ballots, cfg, now)
	if len(current) < len(c.Voters) {
		return Decision{Action: Stay, Reason: fmt.Sprintf("only %d of %d voters have reported in term %d", len(current), len(c.Voters), c.Term)}
	}
	var seen uint64
	for _, b := range current {
		lsn, ok := b.Replicas[pref.ID]
		if !ok || !b.PrimaryReachable {
			return Decision{Action: Stay, Reason: b.Voter + " cannot reach both " + pref.ID + " and the primary"}
		}
		seen = max(seen, lsn)
	}
	if c.PrimaryLSN > seen && c.PrimaryLSN-seen > cfg.FailbackLagBytes {
		return Decision{Action: Stay, Reason: fmt.Sprintf("%s is %d bytes behind; waiting for it to catch up", pref.ID, c.PrimaryLSN-seen)}
	}
	if !quiet.Contains(now) {
		return Decision{Action: Stay, Reason: "outside the quiet hours for switching back"}
	}
	return Decision{Action: Switchover, Candidate: pref.ID, Fence: c.Primary, Term: c.Term + 1,
		Reason: fmt.Sprintf("%s is healthy and caught up; switching back to it in term %d", pref.ID, c.Term+1)}
}
