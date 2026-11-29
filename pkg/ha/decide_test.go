package ha

import (
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 29, 3, 0, 0, 0, time.UTC)

func threeNodes() Cluster {
	return Cluster{
		Members: []Member{{ID: "db-01", Preferred: true}, {ID: "db-02"}, {ID: "db-03"}},
		Voters:  []string{"proxy-1", "proxy-2", "witness"},
		Primary: "db-01", Term: 7, PrimaryLSN: 1000,
		Lease: Lease{Holder: "db-01", Term: 7, Until: t0.Add(-time.Minute)},
	}
}

func lost(voter string, since time.Duration, replicas map[string]uint64) Ballot {
	return Ballot{Voter: voter, Term: 7, At: t0, DownSince: t0.Add(-since), Replicas: replicas}
}

func TestDecide(t *testing.T) {
	cfg := Config{FailoverAfter: 10 * time.Second, MaxLagBytes: 100}
	both := map[string]uint64{"db-02": 990, "db-03": 950}
	cases := []struct {
		name      string
		mutate    func(*Cluster)
		ballots   []Ballot
		want      Action
		candidate string
	}{
		{name: "everyone sees the primary", want: Stay, ballots: []Ballot{
			{Voter: "proxy-1", Term: 7, At: t0, PrimaryReachable: true},
			{Voter: "proxy-2", Term: 7, At: t0, PrimaryReachable: true},
		}},
		// One proxy cut off from the primary is a partial partition: the
		// other may still be writing through it, so promoting would make two.
		{name: "only one voter lost it", want: Stay, ballots: []Ballot{
			lost("proxy-1", time.Minute, both),
			{Voter: "proxy-2", Term: 7, At: t0, PrimaryReachable: true},
		}},
		// A majority, but not for long enough: a blip, not a failure.
		{name: "majority but too briefly", want: Stay, ballots: []Ballot{
			lost("proxy-1", 3*time.Second, both), lost("witness", 3*time.Second, both),
		}},
		{name: "majority long enough promotes the most advanced", want: Promote, candidate: "db-02", ballots: []Ballot{
			lost("proxy-1", time.Minute, map[string]uint64{"db-03": 950}),
			lost("witness", time.Minute, map[string]uint64{"db-02": 990}),
		}},
		// Two-node cluster: one data node and the witness are a majority.
		{name: "two nodes and a witness", want: Promote, candidate: "db-02",
			mutate:  func(c *Cluster) { c.Members = c.Members[:2] },
			ballots: []Ballot{lost("proxy-2", time.Minute, both), lost("witness", time.Minute, both)}},
		// A voter that missed the last failover still thinks term 6 is
		// current; its ballot must not count.
		{name: "ballots from an older term are ignored", want: Stay, ballots: []Ballot{
			lost("proxy-1", time.Minute, both),
			{Voter: "proxy-2", Term: 6, At: t0, DownSince: t0.Add(-time.Minute), Replicas: both},
		}},
		{name: "a stranger's ballot is ignored", want: Stay, ballots: []Ballot{
			lost("proxy-1", time.Minute, both), lost("intruder", time.Minute, both),
		}},
		// Promoting a replica 500 bytes behind would lose 500 bytes of
		// committed writes without anyone being told.
		{name: "too far behind is refused", want: Refuse, candidate: "db-03",
			mutate:  func(c *Cluster) { c.Members[1].Priority = -1 },
			ballots: []Ballot{lost("proxy-1", time.Minute, map[string]uint64{"db-03": 500}), lost("witness", time.Minute, nil)}},
		{name: "nothing promotable is refused", want: Refuse,
			ballots: []Ballot{lost("proxy-1", time.Minute, nil), lost("witness", time.Minute, nil)}},
		// The old primary's lease has not run out and nobody fenced it: it
		// may still be taking writes from a client it can reach.
		{name: "a live lease waits", want: Wait, candidate: "db-02",
			mutate:  func(c *Cluster) { c.Lease.Until = t0.Add(5 * time.Second) },
			ballots: []Ballot{lost("proxy-1", time.Minute, both), lost("witness", time.Minute, both)}},
		{name: "a confirmed fence does not wait for the lease", want: Promote, candidate: "db-02",
			mutate: func(c *Cluster) { c.Lease.Until = t0.Add(5 * time.Second) },
			ballots: []Ballot{lost("proxy-1", time.Minute, both),
				{Voter: "witness", Term: 7, At: t0, DownSince: t0.Add(-time.Minute), Replicas: both, Fenced: true}}},
		// Clock skew: a lease that ran out a second ago by the decider's
		// clock may not have by the holder's.
		{name: "a lease within the skew still waits", want: Wait, candidate: "db-02",
			mutate:  func(c *Cluster) { c.Lease.Until = t0.Add(-time.Second) },
			ballots: []Ballot{lost("proxy-1", time.Minute, both), lost("witness", time.Minute, both)}},
		{name: "equal positions go to priority", want: Promote, candidate: "db-03",
			mutate: func(c *Cluster) { c.Members[2].Priority = 5 },
			ballots: []Ballot{lost("proxy-1", time.Minute, map[string]uint64{"db-02": 990, "db-03": 990}),
				lost("witness", time.Minute, nil)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := threeNodes()
			if tc.mutate != nil {
				tc.mutate(&c)
			}
			d := Decide(c, tc.ballots, cfg, t0)
			if d.Action != tc.want || d.Candidate != tc.candidate {
				t.Fatalf("got %s %q (%s); want %s %q", d.Action, d.Candidate, d.Reason, tc.want, tc.candidate)
			}
			if d.Action == Promote && (d.Term != 8 || d.Fence != "db-01") {
				t.Fatalf("a promotion must fence db-01 and start term 8; got fence %q term %d", d.Fence, d.Term)
			}
		})
	}
}

// The last ballot a voter gave is the one that counts: a voter that lost the
// primary and then saw it again is no longer voting it down.
func TestDecideUsesEachVotersLatestBallot(t *testing.T) {
	c := threeNodes()
	both := map[string]uint64{"db-02": 990}
	d := Decide(c, []Ballot{
		lost("proxy-1", time.Minute, both), lost("witness", time.Minute, both),
		{Voter: "witness", Term: 7, At: t0, PrimaryReachable: true},
	}, Config{}, t0)
	if d.Action != Stay {
		t.Fatalf("got %s (%s); the witness sees the primary again, so only one voter is down", d.Action, d.Reason)
	}
}

// A voter that stops reporting must stop counting. Before ballots carried
// the moment they were cast, a proxy that lost the primary and then died
// kept its last "down" ballot in the decider's hands forever, and with one
// more voter briefly blipping that stale ballot made a majority.
func TestDecideIgnoresStaleBallots(t *testing.T) {
	c := threeNodes()
	both := map[string]uint64{"db-02": 990}
	cfg := Config{FailoverAfter: 10 * time.Second}
	stale := lost("proxy-1", time.Hour, both)
	stale.At = t0.Add(-time.Minute) // older than 3 x FailoverAfter
	unstamped := lost("proxy-2", time.Hour, both)
	unstamped.At = time.Time{}
	future := lost("proxy-2", time.Hour, both)
	future.At = t0.Add(time.Minute) // beyond the clock skew
	for name, b := range map[string]Ballot{"stale": stale, "unstamped": unstamped, "from the future": future} {
		if d := Decide(c, []Ballot{b, lost("witness", time.Minute, both)}, cfg, t0); d.Action != Stay {
			t.Fatalf("%s ballot counted: got %s (%s)", name, d.Action, d.Reason)
		}
	}
	if d := Decide(c, []Ballot{lost("proxy-1", time.Minute, both), lost("witness", time.Minute, both)}, cfg, t0); d.Action != Promote {
		t.Fatalf("two fresh ballots: got %s (%s)", d.Action, d.Reason)
	}
}

// Between two ballots from one voter, the later cast wins whatever order
// they arrive in: a delayed "down" must not undo a newer "reachable".
func TestDecideLatestByCastTime(t *testing.T) {
	c := threeNodes()
	both := map[string]uint64{"db-02": 990}
	late := lost("witness", time.Minute, both)
	late.At = t0.Add(-5 * time.Second)
	d := Decide(c, []Ballot{lost("proxy-1", time.Minute, both),
		{Voter: "witness", Term: 7, At: t0, PrimaryReachable: true}, late}, Config{}, t0)
	if d.Action != Stay {
		t.Fatalf("got %s (%s); the witness's newest ballot sees the primary", d.Action, d.Reason)
	}
}

func TestLease(t *testing.T) {
	l := Lease{Holder: "db-01", Until: t0}
	if l.Renew(t0, time.Minute, 1, 3).Until != t0 {
		t.Fatal("renewed with 1 of 3 acks; a minority must not keep a primary writing")
	}
	if got := l.Renew(t0, time.Minute, 2, 3).Until; !got.Equal(t0.Add(time.Minute)) {
		t.Fatalf("2 of 3 acks renewed until %s", got)
	}
	if (Lease{}).Valid(t0, time.Hour) {
		t.Fatal("an empty lease is held by nobody")
	}
}
