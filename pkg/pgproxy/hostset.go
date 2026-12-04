// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// hostSet is the servers of a route with Hosts or a Target, and the choice
// among them. It is shared by every driver of the route, a ClientLogin route's
// per-user ones included, so what one dial learns about a server the next one
// knows.
//
// Only dials consult it: a connection, once made, stays on its server until it
// is closed, by a failure or by MaxConnLifetime. That bound is also what moves
// connections back onto a replica that has returned.
type hostSet struct {
	target string
	want   int32
	hosts  []*host

	// next is where the next standby dial starts its turn.
	next atomic.Uint32
}

// HostStat is one server of a route, as RouteStats reports it.
type HostStat struct {
	// Address is the server's host:port.
	Address string
	// Role is "primary" or "standby" as the server said at its last login, or
	// "" when no login has reached it yet.
	Role string
	// Down says the last dial failed, within the last few seconds.
	Down bool
}

// newHostSet is the servers of route, whose Upstream parsed as base, or nil
// for a route that dials its one server as it always has.
func newHostSet(route Route, base *upstream) (*hostSet, error) {
	if len(route.Hosts) == 0 && route.Target == TargetAny {
		return nil, nil
	}
	if base.network != "tcp" && len(route.Hosts) > 0 {
		return nil, errors.New("pgproxy: Hosts need an Upstream on TCP, not a Unix socket")
	}
	set := &hostSet{target: route.Target, want: wants(route.Target), hosts: []*host{{server: base}}}
	for _, address := range route.Hosts {
		server, err := base.at(address)
		if err != nil {
			return nil, err
		}
		set.hosts = append(set.hosts, &host{server: server})
	}
	return set, nil
}

// order is the hosts in the order to try them for one dial: those of the kind
// the target wants first, then those not known yet (with them, for standby), then the other kind, and
// those that failed a moment ago last. A standby dial starts each rank at the
// next host in turn, which spreads connections over the replicas.
func (s *hostSet) order(now int64) []*host {
	n := len(s.hosts)
	start := 0
	if s.target == TargetStandby {
		start = int((s.next.Add(1) - 1) % uint32(n))
	}
	out := make([]*host, 0, n)
	for rank := range 4 {
		for i := range n {
			h := s.hosts[(start+i)%n]
			if s.rank(h, now) == rank {
				out = append(out, h)
			}
		}
	}
	return out
}

// rank is h's place in a dial's order. A standby dial ranks a server not
// known yet with the replicas, so that every replica takes its turn from the
// start; a primary dial tries the one it knows first.
func (s *hostSet) rank(h *host, now int64) int {
	r := h.rank(s.want, now)
	if r == 1 && s.target == TargetStandby {
		return 0
	}
	return r
}

// connect logs in to a server the target accepts. as turns a host's server
// into the login to dial it with, which a ClientLogin driver uses to sign in
// as its client.
func (s *hostSet) connect(ctx context.Context, as func(*upstream) *upstream, extra [][2]string) (*login, *upstream, error) {
	var (
		fallback       *login
		fallbackServer *upstream
		last           error
	)
	for _, h := range s.order(time.Now().UnixNano()) {
		if ctx.Err() != nil {
			break
		}
		server := as(h.server)
		established, err := server.connect(ctx, extra...)
		if err != nil {
			h.failed(time.Now().UnixNano())
			last = err
			continue
		}
		if s.want == roleUnknown {
			h.answered(roleUnknown)
			return established, server, nil
		}
		role, err := established.role(ctx, server.timeout)
		if err != nil {
			established.close()
			h.failed(time.Now().UnixNano())
			last = err
			continue
		}
		h.answered(role)
		if role == s.want {
			if fallback != nil {
				fallback.close()
			}
			return established, server, nil
		}
		if s.target == TargetStandby && fallback == nil {
			// The primary, kept in case no replica answers.
			fallback, fallbackServer = established, server
			continue
		}
		established.close()
		last = fmt.Errorf("pgproxy: %s is a %s", h.server.address, roleName(role))
	}
	if fallback != nil {
		return fallback, fallbackServer, nil
	}
	if last == nil {
		last = context.Cause(ctx)
	}
	if last == nil {
		last = errors.New("pgproxy: the route has no server")
	}
	return nil, nil, fmt.Errorf("pgproxy: no server of the route is a %s: %w", roleName(s.want), last)
}

// stats reports each host.
func (s *hostSet) stats() []HostStat {
	now := time.Now().UnixNano()
	out := make([]HostStat, len(s.hosts))
	for i, h := range s.hosts {
		out[i] = HostStat{Address: h.server.address, Role: roleName(h.role.Load()), Down: h.down(now)}
	}
	return out
}

// validateHosts checks a route's Hosts and Target before anything is parsed.
func validateHosts(r Route) error {
	switch r.Target {
	case TargetAny, TargetPrimary, TargetStandby:
	default:
		return fmt.Errorf("pgproxy: the route for %q has Target %q; use %q, %q or %q", r.Database, r.Target, TargetAny, TargetPrimary, TargetStandby)
	}
	seen := make(map[string]bool, len(r.Hosts))
	for _, address := range r.Hosts {
		if _, _, err := splitHostPort(address); err != nil {
			return fmt.Errorf("pgproxy: the route for %q: %w", r.Database, err)
		}
		if seen[address] {
			return fmt.Errorf("pgproxy: the route for %q names %s twice", r.Database, address)
		}
		seen[address] = true
	}
	return nil
}

// splitHostPort reads one of Hosts: a host name or address and a port.
func splitHostPort(address string) (string, int, error) {
	name, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", 0, fmt.Errorf("%q is not host:port", address)
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		return "", 0, fmt.Errorf("%q has no valid port", address)
	}
	if name == "" || strings.HasPrefix(name, "/") || strings.ContainsAny(name, ",/?#@ ") {
		return "", 0, fmt.Errorf("%q is not a host name or address", address)
	}
	return name, number, nil
}
