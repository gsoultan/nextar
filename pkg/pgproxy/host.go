// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"sync/atomic"
	"time"
)

// hostRetryAfter is how long a server that failed a dial is tried only after
// every other one. Long enough that a dead primary does not cost each new
// connection a connect timeout, short enough that one back from a restart is
// used again within seconds.
const hostRetryAfter = 3 * time.Second

// host is one server of a route with several, and what the proxy last learnt
// about it. Both fields are read and written from any dialing goroutine.
type host struct {
	server *upstream

	// downUntil is when, in Unix nanoseconds, the host is tried in turn again
	// after a failed dial; zero when it is not down.
	downUntil atomic.Int64

	// role is the kind of server it was found to be at its last login.
	role atomic.Int32
}

// down reports whether the host failed a dial too recently to be tried first.
func (h *host) down(now int64) bool {
	return h.downUntil.Load() > now
}

// failed marks the host as down for hostRetryAfter.
func (h *host) failed(now int64) {
	h.downUntil.Store(now + int64(hostRetryAfter))
}

// answered records a login and the role the server reported with it.
func (h *host) answered(role int32) {
	h.downUntil.Store(0)
	h.role.Store(role)
}

// rank orders the host for a target: 0 is what the target wants, 1 not known
// yet, 2 the other kind, 3 down. Lower is tried first.
func (h *host) rank(want int32, now int64) int {
	switch role := h.role.Load(); {
	case h.down(now):
		return 3
	case want == roleUnknown || role == want:
		return 0
	case role == roleUnknown:
		return 1
	}
	return 2
}
