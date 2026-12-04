// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"errors"
	"fmt"
	"slices"

	"github.com/gsoultan/nextar/pkg/pooling"
)

// AnyDatabase is the Route.Database that serves a client asking for a database
// no other route names, as PgBouncer's "*" entry does.
const AnyDatabase = "*"

// Route sends the clients that ask for one database, optionally as one user, to
// one upstream through a pool of its own.
//
// Several routes are what let one listener stand in for a PgBouncer that serves
// several databases on one port. Each route keeps its own server connections:
// two databases are two sets of PostgreSQL backends, and one that is saturated
// cannot take the other's.
type Route struct {
	// Database is the database name a client asks for in its startup packet,
	// or AnyDatabase. A client that names none asks, as with PostgreSQL itself,
	// for the database named after its user.
	Database string

	// User, when set, limits the route to clients signing in as that user. A
	// route for the same Database without one serves every other user.
	User string

	// Upstream is the connection string this route's backends log in with. Its
	// credentials are the proxy's, not the clients' — unless ClientLogin is set.
	Upstream string

	// ClientLogin signs backends in as the connecting client rather than as
	// Upstream's user, so the server sees each application's own role, its
	// grants and its row-level security. Upstream then gives the server,
	// database and TLS settings, and its user and password, if any, are not
	// used.
	//
	// The proxy never has the client's password. It signs in with the keys the
	// client proved over SCRAM, which work only if the verifier the client was
	// checked against is the server's own: one AuthLookup read, or one copied
	// into the userlist from pg_authid. A role whose password changed since
	// signs in with its new keys from its next login.
	//
	// Each user gets a pool of its own, as in PgBouncer, and Pool.MaxConns is
	// per user: the server may see that many backends for every role in use.
	ClientLogin bool

	// Hosts are further servers for the route, as host:port, besides
	// Upstream's: a primary's replicas, or the servers it may fail over to.
	// Each is signed in to with Upstream's user, password, database, settings
	// and TLS mode; Upstream's own host is the first server. Target chooses
	// among them for each new connection.
	Hosts []string

	// Target is which of the route's servers a new connection goes to:
	// TargetAny (the default), TargetPrimary or TargetStandby. It applies to
	// a route of one server too: TargetPrimary then refuses to pool a server
	// that has become a standby.
	Target string

	// Pool configures this route's pool. MaxConns is per route.
	Pool pooling.Config

	// Pinning, when set, replaces Config.Pinning for this route.
	Pinning *Pinning
}

// routeKey is what a route is found by.
type routeKey struct {
	database string
	user     string
}

func (r Route) key() routeKey {
	return routeKey{database: r.Database, user: r.User}
}

// withDefaults returns a copy with the pool's unset fields populated.
func (r Route) withDefaults() Route {
	r.Pool = r.Pool.WithDefaults()
	return r
}

// validate reports why the route cannot be used, if it cannot.
func (r Route) validate() error {
	if r.Database == "" {
		return errors.New("pgproxy: a Route needs a Database, or AnyDatabase")
	}
	if r.User != "" && r.Database == AnyDatabase {
		return fmt.Errorf("pgproxy: the AnyDatabase route cannot be limited to user %q", r.User)
	}
	if r.Upstream == "" {
		return fmt.Errorf("pgproxy: the route for %q needs an Upstream", r.Database)
	}
	if r.Pinning != nil {
		if err := r.Pinning.validate(); err != nil {
			return err
		}
	}
	if err := validateHosts(r); err != nil {
		return err
	}
	return r.Pool.Validate()
}

// sameServer reports whether two routes run the same pool: everything but the
// pinning, which a running pool takes on as it is.
func (r Route) sameServer(o Route) bool {
	return r.Database == o.Database && r.User == o.User && r.Upstream == o.Upstream &&
		r.ClientLogin == o.ClientLogin && r.Pool == o.Pool && r.Target == o.Target && slices.Equal(r.Hosts, o.Hosts)
}

// pinning is the route's pinning, or none for a route made by hand.
func (r Route) pinning() Pinning {
	if r.Pinning == nil {
		return Pinning{}
	}
	return *r.Pinning
}
