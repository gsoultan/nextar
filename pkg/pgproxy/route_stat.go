// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import "github.com/gsoultan/nextar/pkg/gpool"

// RouteStat is one route's pool, as RouteStats reports it.
type RouteStat struct {
	Database string
	User     string
	// Stat is the route's real PostgreSQL connections.
	Stat gpool.Stat
	// Waiting is the sessions queued for one of them.
	Waiting int
	// Pinned is the connections held by pinned clients, MaxPinned how many
	// may be, and PinsRefused the statements refused at that cap since start.
	Pinned      int
	MaxPinned   int
	PinsRefused int64
	// Traffic is what this pool has relayed since it was made: a Reload
	// that replaces the route starts it again from zero.
	Traffic Traffic
	// Hosts is each of the route's servers and what the proxy last learnt
	// about it, for a route with Hosts or a Target; nil otherwise.
	Hosts []HostStat
}
