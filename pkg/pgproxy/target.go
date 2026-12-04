// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

// Route.Target values: which of a route's servers a new connection goes to.
const (
	// TargetAny is the first server that accepts the login, in the order
	// given, without asking which kind it is. It is what a route with one
	// server has always done, and the default.
	TargetAny = ""

	// TargetPrimary is the server that accepts writes: the one not in
	// recovery. After a failover, new connections find the promoted server
	// by themselves; libpq calls this target_session_attrs=read-write.
	TargetPrimary = "primary"

	// TargetStandby spreads connections over the servers in recovery, the
	// read replicas, in turn. When none is reachable it falls back to the
	// primary, so reads keep working while every replica is down; libpq
	// calls this target_session_attrs=prefer-standby.
	TargetStandby = "standby"
)

// The kind of server a host was last found to be.
const (
	roleUnknown int32 = iota
	rolePrimary
	roleStandby
)

// roleName is a role as HostStat reports it.
func roleName(role int32) string {
	switch role {
	case rolePrimary:
		return "primary"
	case roleStandby:
		return "standby"
	}
	return ""
}

// wants is the role a target asks for, roleUnknown for any.
func wants(target string) int32 {
	switch target {
	case TargetPrimary:
		return rolePrimary
	case TargetStandby:
		return roleStandby
	}
	return roleUnknown
}
