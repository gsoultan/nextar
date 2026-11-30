package ha

import (
	"testing"
	"time"
)

func TestDecideFailback(t *testing.T) {
	quiet := Window{Start: 1 * time.Hour, End: 5 * time.Hour} // 01:00-05:00 UTC; t0 is 03:00
	afterFailover := func() Cluster {
		c := threeNodes()
		c.Primary, c.Term, c.PrimaryLSN = "db-02", 8, 5000
		return c
	}
	seesAll := func(voter string, prefLSN uint64) Ballot {
		return Ballot{Voter: voter, Term: 8, At: t0, PrimaryReachable: true, Replicas: map[string]uint64{"db-01": prefLSN, "db-03": 5000}}
	}
	all := func(lsn uint64) []Ballot {
		return []Ballot{seesAll("proxy-1", lsn), seesAll("proxy-2", lsn), seesAll("witness", lsn)}
	}
	stamped := func(bs []Ballot, at time.Time) []Ballot {
		for i := range bs {
			bs[i].At = at
		}
		return bs
	}
	cases := []struct {
		name    string
		c       Cluster
		ballots []Ballot
		at      time.Time
		want    Action
	}{
		{name: "caught up in quiet hours switches back", c: afterFailover(), ballots: all(5000), at: t0, want: Switchover},
		{name: "still behind waits", c: afterFailover(), ballots: all(4000), at: t0, want: Stay},
		{name: "outside quiet hours waits", c: afterFailover(), ballots: stamped(all(5000), t0.Add(6*time.Hour)), at: t0.Add(6 * time.Hour), want: Stay},
		// Switching back while one proxy cannot reach the preferred node
		// would send its clients to a primary it cannot see.
		{name: "a voter that cannot reach it waits", c: afterFailover(),
			ballots: []Ballot{seesAll("proxy-1", 5000), seesAll("proxy-2", 5000),
				{Voter: "witness", Term: 8, At: t0, PrimaryReachable: true, Replicas: map[string]uint64{"db-03": 5000}}},
			at: t0, want: Stay},
		{name: "a voter that has not reported waits", c: afterFailover(), ballots: all(5000)[:2], at: t0, want: Stay},
		{name: "already on the preferred node", c: threeNodes(), ballots: all(5000), at: t0, want: Stay},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := DecideFailback(tc.c, tc.ballots, Config{}, quiet, tc.at)
			if d.Action != tc.want {
				t.Fatalf("got %s (%s); want %s", d.Action, d.Reason, tc.want)
			}
			if d.Action == Switchover && (d.Candidate != "db-01" || d.Fence != "db-02" || d.Term != 9) {
				t.Fatalf("switchover to %q fencing %q in term %d; want db-01, db-02, 9", d.Candidate, d.Fence, d.Term)
			}
		})
	}
}

func TestWindowOverMidnight(t *testing.T) {
	w := Window{Start: 22 * time.Hour, End: 2 * time.Hour}
	for h, want := range map[int]bool{23: true, 1: true, 2: false, 12: false, 22: true} {
		at := time.Date(2026, 11, 29, h, 0, 0, 0, time.UTC)
		if got := w.Contains(at); got != want {
			t.Errorf("%02d:00 in 22:00-02:00 = %v, want %v", h, got, want)
		}
	}
}
