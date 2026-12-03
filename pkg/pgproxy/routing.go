// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

// routing is the proxy's routes as one immutable value. A Reload builds a new
// one and swaps it in whole, so a handshake looking a route up never sees half
// of a change.
type routing struct {
	byKey map[routeKey]*pool
	pools []*pool
}

// lookup finds the pool for a client: the route for its database and user,
// then the one for its database, then AnyDatabase. Nil means no route serves it.
func (r *routing) lookup(database, user string) *pool {
	if pl := r.byKey[routeKey{database: database, user: user}]; pl != nil {
		return pl
	}
	if pl := r.byKey[routeKey{database: database}]; pl != nil {
		return pl
	}
	return r.byKey[routeKey{database: AnyDatabase}]
}

// add puts a pool in the routing under a key.
func (r *routing) add(key routeKey, pl *pool) {
	r.byKey[key] = pl
	r.pools = append(r.pools, pl)
}

// resizable reports the pool of this routing that runs this route but for its
// pool size, if its ceiling can be moved to the route's in place, or nil.
func (r *routing) resizable(route Route) *pool {
	if r == nil {
		return nil
	}
	pl := r.byKey[route.key()]
	if pl == nil || !pl.resizableTo(route) {
		return nil
	}
	return pl
}

// find reports the pool of this routing that runs exactly this route, so a
// Reload can keep it, or nil. A nil routing has none.
func (r *routing) find(route Route) *pool {
	if r == nil {
		return nil
	}
	if pl := r.byKey[route.key()]; pl != nil && pl.route.sameServer(route) {
		return pl
	}
	return nil
}
