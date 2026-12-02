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
}
