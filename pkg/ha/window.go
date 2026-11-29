package ha

import "time"

// Window is a daily span of quiet time, as offsets from midnight in Loc. A
// window that ends before it starts runs over midnight (22:00 to 02:00).
type Window struct {
	Start, End time.Duration
	Loc        *time.Location
}

// Contains reports whether t falls in the window.
func (w Window) Contains(t time.Time) bool {
	loc := w.Loc
	if loc == nil {
		loc = time.UTC
	}
	t = t.In(loc)
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
	at := t.Sub(day)
	if w.Start <= w.End {
		return at >= w.Start && at < w.End
	}
	return at >= w.Start || at < w.End
}
