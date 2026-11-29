package ha

import (
	"cmp"
	"fmt"
	"slices"
	"time"
)

// Decide says whether the cluster should fail over now, given the latest
// ballot from each voter.
//
// In order:
//
//  1. Only ballots from known voters in the current term, cast within
//     BallotMaxAge, count, one per voter (the latest wins). Older terms are
//     a voter that missed a failover; it is ignored rather than allowed to
//     undo one. A stale ballot is a voter that went quiet; it counts as
//     saying nothing.
//  2. A majority of all voters must have failed to reach the primary, each
//     for at least FailoverAfter. Fewer is a partial partition: the primary
//     stays, because the voters that do see it may still be writing through it.
//  3. The candidate is the promotable member, other than the primary, that
//     the most advanced report puts furthest ahead; ties go to priority, then
//     to ID so every decider picks the same one. A candidate further behind
//     than MaxLagBytes is refused: promoting it would silently lose writes.
//  4. While the old primary's lease may still be valid, and no voter has
//     confirmed it fenced, the answer is Wait: promoting now could make two
//     primaries.
func Decide(c Cluster, ballots []Ballot, cfg Config, now time.Time) Decision {
	cfg = cfg.WithDefaults()
	current := latestPerVoter(c, ballots, cfg, now)

	down, fenced := 0, false
	for _, b := range current {
		if !b.PrimaryReachable && !b.DownSince.IsZero() && now.Sub(b.DownSince) >= cfg.FailoverAfter {
			down++
		}
		fenced = fenced || b.Fenced
	}
	if !majority(down, len(c.Voters)) {
		return Decision{Action: Stay, Reason: fmt.Sprintf(
			"%d of %d voters have lost the primary for %s; a majority is needed", down, len(c.Voters), cfg.FailoverAfter)}
	}

	cand, lsn, ok := candidate(c, current)
	if !ok {
		return Decision{Action: Refuse, Fence: c.Primary,
			Reason: "the primary is down and no replica that may be promoted automatically can be reached"}
	}
	lost := uint64(0)
	if c.PrimaryLSN > lsn {
		lost = c.PrimaryLSN - lsn
	}
	if lost > cfg.MaxLagBytes {
		return Decision{Action: Refuse, Candidate: cand, Fence: c.Primary, LostBytes: lost,
			Reason: fmt.Sprintf("the most advanced replica, %s, is %d bytes behind, more than the %d allowed; promoting it would lose writes",
				cand, lost, cfg.MaxLagBytes)}
	}
	d := Decision{Candidate: cand, Fence: c.Primary, Term: c.Term + 1, LostBytes: lost}
	if !fenced && c.Lease.Holder == c.Primary && c.Lease.Valid(now, cfg.ClockSkew) {
		d.Action = Wait
		d.Reason = fmt.Sprintf("the primary %s may still hold its lease until %s; waiting for it to run out or be fenced",
			c.Primary, c.Lease.Until.Add(cfg.ClockSkew).Format(time.RFC3339))
		return d
	}
	d.Action = Promote
	d.Reason = fmt.Sprintf("%d of %d voters lost %s; promoting %s in term %d", down, len(c.Voters), c.Primary, cand, d.Term)
	return d
}

// latestPerVoter keeps, for each known voter, its latest fresh ballot in the
// current term. Among ballots cast at the same moment, the last given wins.
func latestPerVoter(c Cluster, ballots []Ballot, cfg Config, now time.Time) map[string]Ballot {
	out := make(map[string]Ballot, len(c.Voters))
	for _, b := range ballots {
		if b.Term != c.Term || !c.isVoter(b.Voter) || !fresh(b, cfg, now) {
			continue
		}
		if prev, ok := out[b.Voter]; ok && b.At.Before(prev.At) {
			continue
		}
		out[b.Voter] = b
	}
	return out
}

// fresh reports whether b was cast recently enough to count. A ballot from
// the future beyond the allowed clock skew is not trusted either.
func fresh(b Ballot, cfg Config, now time.Time) bool {
	if b.At.IsZero() {
		return false
	}
	return now.Sub(b.At) <= cfg.BallotMaxAge && b.At.Sub(now) <= cfg.ClockSkew
}

// candidate picks the replica to promote, with the furthest position any
// voter reported for it.
func candidate(c Cluster, current map[string]Ballot) (string, uint64, bool) {
	best := map[string]uint64{}
	for _, b := range current {
		for id, lsn := range b.Replicas {
			if id == c.Primary {
				continue
			}
			if m, ok := c.Member(id); !ok || !m.Promotable() {
				continue
			}
			best[id] = max(best[id], lsn)
		}
	}
	if len(best) == 0 {
		return "", 0, false
	}
	ids := make([]string, 0, len(best))
	for id := range best {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b string) int {
		if n := cmp.Compare(best[b], best[a]); n != 0 {
			return n
		}
		ma, _ := c.Member(a)
		mb, _ := c.Member(b)
		if n := cmp.Compare(mb.Priority, ma.Priority); n != 0 {
			return n
		}
		return cmp.Compare(a, b)
	})
	return ids[0], best[ids[0]], true
}
