// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"errors"
	"fmt"
	"time"

	"github.com/gsoultan/nextar/pkg/pooling"
)

const (
	DefaultListen         = "127.0.0.1:6432"
	defaultCleanupTimeout = 5 * time.Second

	// DefaultMaxClients bounds concurrent client sessions. A session is about a
	// kilobyte and a descriptor, which is cheap and still not free, so an
	// unbounded listener is an exhaustion vector rather than a feature.
	DefaultMaxClients = 1000

	// warmTimeout bounds the connection opened to learn the server's settings
	// before any client is told them. Bounded because it runs before the listener
	// accepts: a server that is slow to answer must delay startup, not prevent it.
	warmTimeout = 10 * time.Second

	// replicationDialTimeout bounds the dedicated connection opened for a
	// replication client, which is dialed while that client waits in startup.
	replicationDialTimeout = 10 * time.Second

	// defaultMaxPreparedStatements matches pgx's own default statement cache
	// rather than PgBouncer's 200, because the two limits interact: a client
	// caches statement names on its side and only ever Binds them afterwards, so
	// a proxy that remembers fewer than the client does turns into "prepared
	// statement does not exist" the first time that client moves backends. The
	// bound exists to stop unbounded growth, and 512 does that while leaving a
	// default-configured pgx client working.
	defaultMaxPreparedStatements = 512
)

// Config is everything the proxy needs to run. There is no config file: flags
// are parsed in main and land here, so the proxy stays one struct a test can
// construct directly.
type Config struct {
	// Listen is the address clients connect to.
	Listen string

	// ListenUnix, when set, is a unix socket path clients may also connect to,
	// such as /var/run/postgresql/.s.PGSQL.6432 — where libpq looks for a
	// server on port 6432 when it is given a directory as its host. A socket
	// file left behind by a process that has gone is replaced; one something
	// still answers on is not, and Listen fails.
	ListenUnix string

	// Upstream is the PostgreSQL connection string the proxy pools against. It
	// carries the proxy's own credentials, which are not the clients'. Every
	// client reaches it, whichever database it asks for. Give Upstream or
	// Routes, not both.
	Upstream string

	// Routes sends clients to different upstreams by the database, and
	// optionally the user, they ask for, each through a pool of its own. A
	// client no route serves is refused with "database does not exist".
	Routes []Route

	// Userlist is the path to the file of client credentials. It may be left
	// out when AuthLookup is given; when both are, the userlist is asked first.
	Userlist string

	// AuthLookup is a postgres:// connection string for a role the proxy signs
	// in as to look up client credentials, as PgBouncer's auth_user does. A
	// client the userlist does not name is checked against the SCRAM verifier
	// PostgreSQL holds for it now, so a password changed in PostgreSQL takes
	// effect at the next login and the proxy never stores app passwords.
	//
	// A role whose secret is md5, or that has none, is refused: only a SCRAM
	// verifier can be checked without the password.
	AuthLookup string

	// AuthQuery returns the verifier for the user given as $1, in its last
	// column, so PgBouncer's "SELECT usename, passwd FROM ..." form works as it
	// is. Defaults to DefaultAuthQuery, which reads pg_authid and so needs a
	// superuser. For a lookup role that is not one, create as a superuser
	//
	//	CREATE FUNCTION pgproxy.lookup(name text) RETURNS text
	//	  LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS
	//	  $$ SELECT rolpassword FROM pg_authid WHERE rolname = name AND rolcanlogin $$;
	//	REVOKE ALL ON FUNCTION pgproxy.lookup(text) FROM PUBLIC;
	//	GRANT EXECUTE ON FUNCTION pgproxy.lookup(text) TO pgproxy_lookup;
	//
	// and set AuthQuery to "SELECT pgproxy.lookup($1)".
	AuthQuery string

	// MaxClients bounds concurrent client sessions.
	MaxClients int

	// MaxPreparedStatements bounds how many named prepared statements are
	// remembered, both per client session and per pooled backend. Defaults to
	// defaultMaxPreparedStatements; negative is unlimited.
	//
	// Nothing deallocates a prepared statement when a client disconnects, so
	// without a bound both sets grow at the client's discretion — the proxy's
	// heap by one Parse message per name, and the server's by one statement per
	// name, on a connection that outlives every client that touched it.
	//
	// At the limit the least recently used is discarded. On a backend it is also
	// closed on the server, so the two stay in step; the client that prepared it
	// is unaffected, because its own set still holds the Parse and replays it
	// wherever it lands next. Past the limit on the *client's* set, the oldest
	// statements stop being replayable, and a client that binds one after moving
	// backends gets the server's own error for a statement that is not there.
	//
	// Setting this negative reinstates the unbounded growth it exists to prevent.
	MaxPreparedStatements int

	// MaxReplicationClients bounds clients connected with the replication
	// startup parameter. Each gets a server connection of its own, outside the
	// pool, for as long as it stays: a replication stream never reaches a
	// transaction boundary, so there is nothing to multiplex.
	//
	// Zero, the default, refuses them. Every client of this proxy reaches the
	// server as the one upstream role, so enabling this lets anyone in the
	// userlist read the WAL that role may read; that is a decision, not a
	// default. Each one also occupies a walsender, of which the server has
	// max_wal_senders.
	MaxReplicationClients int

	// Pool is the shared engine's configuration for Upstream. MaxConns here is
	// the number of real PostgreSQL backends, which is the number this whole
	// exercise exists to keep small. With Routes, each route has its own.
	Pool pooling.Config

	// Pinning keeps a client on one server connection while it holds session
	// state; see Pinning. It applies to every route that does not set its own,
	// and a Reload changes it without a restart.
	Pinning Pinning

	// TLSCert and TLSKey enable TLS on the client side. Without them a client's
	// SSLRequest is refused and credentials cross the client link protected only
	// by SCRAM, which authenticates but does not encrypt.
	TLSCert string
	TLSKey  string
}

// WithDefaults returns a copy with unset fields populated.
func (c Config) WithDefaults() Config {
	if c.Listen == "" {
		c.Listen = DefaultListen
	}
	if c.MaxClients == 0 {
		c.MaxClients = DefaultMaxClients
	}
	if c.MaxPreparedStatements == 0 {
		c.MaxPreparedStatements = defaultMaxPreparedStatements
	}
	c.Pool = c.Pool.WithDefaults()
	c.Routes = withRouteDefaults(c.Routes)
	return c
}

func withRouteDefaults(routes []Route) []Route {
	if routes == nil {
		return nil
	}
	out := make([]Route, len(routes))
	for i, r := range routes {
		out[i] = r.withDefaults()
	}
	return out
}

// routes reports the routes the proxy runs: Routes, or Upstream as the one
// route every client takes.
func (c Config) routes() []Route {
	if len(c.Routes) == 0 {
		return []Route{{Database: AnyDatabase, Upstream: c.Upstream, Pool: c.Pool, Pinning: &c.Pinning}}
	}
	out := make([]Route, len(c.Routes))
	for i, r := range c.Routes {
		if r.Pinning == nil {
			r.Pinning = &c.Pinning
		}
		out[i] = r
	}
	return out
}

// Validate reports why the config cannot be used, if it cannot.
func (c Config) Validate() error {
	if c.Upstream == "" && len(c.Routes) == 0 {
		return errors.New("pgproxy: Upstream connection string or Routes is required")
	}
	if c.Upstream != "" && len(c.Routes) > 0 {
		return errors.New("pgproxy: give Upstream or Routes, not both")
	}
	if err := validateRoutes(c.Routes); err != nil {
		return err
	}
	if c.Userlist == "" && c.AuthLookup == "" {
		return errors.New("pgproxy: Userlist or AuthLookup is required; the proxy will not run unauthenticated")
	}
	if c.AuthQuery != "" && c.AuthLookup == "" {
		return errors.New("pgproxy: AuthQuery is run by AuthLookup, which is not given")
	}
	if (c.TLSCert == "") != (c.TLSKey == "") {
		return errors.New("pgproxy: TLSCert and TLSKey must be given together")
	}
	if c.MaxClients < 0 {
		return fmt.Errorf("pgproxy: MaxClients must not be negative, got %d", c.MaxClients)
	}
	if c.MaxReplicationClients < 0 {
		return fmt.Errorf("pgproxy: MaxReplicationClients must not be negative, got %d", c.MaxReplicationClients)
	}
	if err := c.Pinning.validate(); err != nil {
		return err
	}
	return c.Pool.Validate()
}

// sameListeners reports whether next differs from c only in what Reload may
// change: the routes and the client credentials.
func (c Config) sameListeners(next Config) bool {
	c.Upstream, c.Routes, c.Pool, c.Userlist, c.AuthLookup, c.AuthQuery, c.Pinning = "", nil, pooling.Config{}, "", "", "", Pinning{}
	next.Upstream, next.Routes, next.Pool, next.Userlist, next.AuthLookup, next.AuthQuery, next.Pinning = "", nil, pooling.Config{}, "", "", "", Pinning{}
	return c.Listen == next.Listen && c.ListenUnix == next.ListenUnix && c.MaxClients == next.MaxClients &&
		c.MaxPreparedStatements == next.MaxPreparedStatements && c.MaxReplicationClients == next.MaxReplicationClients &&
		c.TLSCert == next.TLSCert && c.TLSKey == next.TLSKey
}

func validateRoutes(routes []Route) error {
	seen := make(map[routeKey]bool, len(routes))
	for _, r := range routes {
		if err := r.validate(); err != nil {
			return err
		}
		if seen[r.key()] {
			return fmt.Errorf("pgproxy: two routes for database %q and user %q", r.Database, r.User)
		}
		seen[r.key()] = true
	}
	return nil
}
