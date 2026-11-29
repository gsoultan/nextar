package ha

import "time"

// Lease is the primary's right to take writes. The primary renews it with a
// majority of voters; a primary that cannot renew stops taking writes when
// it runs out. A replica is promoted only once the old primary's lease has
// run out (or it was fenced), so there is never a moment with two primaries
// that both believe they may write.
type Lease struct {
	// Holder is the member that holds it.
	Holder string
	// Term is the term it was granted in.
	Term uint64
	// Until is when it runs out unless renewed.
	Until time.Time
}

// Valid reports whether the lease may still be in force at now. ClockSkew
// is added, because the holder's clock and the decider's are not the same.
func (l Lease) Valid(now time.Time, skew time.Duration) bool {
	return l.Holder != "" && now.Before(l.Until.Add(skew))
}

// Renew grants the lease again for d from now, when acks votes from a
// majority of voters say they still see the holder. It returns the lease
// unchanged otherwise.
func (l Lease) Renew(now time.Time, d time.Duration, acks, voters int) Lease {
	if !majority(acks, voters) {
		return l
	}
	l.Until = now.Add(d)
	return l
}

func majority(n, of int) bool { return of > 0 && n*2 > of }
