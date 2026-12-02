// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/nextar/pkg/pooling"
)

// Several routes on one listener are what let the proxy stand in for a
// PgBouncer that serves several databases on one port. These tests need a real
// PostgreSQL, as the rest of the proxy's do.

const betaDatabase = "pgproxy_beta"

// routedProxy is a running proxy with routes, and what a test needs to talk to
// it and to change it.
type routedProxy struct {
	proxy  *Proxy
	config Config
}

// url is a client connection string for a database on this proxy.
func (r *routedProxy) url(database string) string {
	return fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=disable", proxyUser, proxyPassword, r.proxy.Addr(), database)
}

func startRouted(t *testing.T, configure func(*Config)) *routedProxy {
	t.Helper()

	credential, err := deriveVerifier(proxyPassword, defaultSCRAMIterations)
	if err != nil {
		t.Fatalf("deriveVerifier() = %v", err)
	}
	userlist := filepath.Join(t.TempDir(), "userlist.txt")
	if err := os.WriteFile(userlist, []byte(proxyUser+":"+credential.String()+"\n"), 0o600); err != nil {
		t.Fatalf("WriteFile() = %v", err)
	}
	config := Config{Listen: "127.0.0.1:0", Userlist: userlist}
	configure(&config)

	proxy, err := New(config)
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	if err := proxy.Listen(); err != nil {
		t.Fatalf("Listen() = %v", err)
	}
	served := make(chan error, 1)
	go func() { served <- proxy.Serve() }()
	t.Cleanup(func() {
		proxy.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve() = %v", err)
		}
	})
	return &routedProxy{proxy: proxy, config: config}
}

// onDatabase is an upstream URL that logs in to another database.
func onDatabase(t *testing.T, name, database string) string {
	t.Helper()
	parsed, err := url.Parse(upstreamURL(t, name))
	if err != nil {
		t.Fatalf("url.Parse() = %v", err)
	}
	parsed.Path = "/" + database
	return parsed.String()
}

// ensureBeta creates the second database the routes send to, once.
func ensureBeta(t *testing.T) {
	t.Helper()
	admin := connect(t, upstreamURL(t, observerName))
	if _, err := admin.simple("CREATE DATABASE " + betaDatabase); err != nil && sqlState(err) != "42P04" {
		t.Fatalf("CREATE DATABASE = %v", err)
	}
}

// backendsOf counts PostgreSQL backends by application name, from outside the
// proxy.
func backendsOf(t *testing.T, name string) int {
	t.Helper()
	observer := connect(t, upstreamURL(t, observerName))
	count, err := observer.number("SELECT count(*)::int FROM pg_stat_activity WHERE application_name = $1", name)
	if err != nil {
		t.Fatalf("count backends = %v", err)
	}
	return count
}

// Each client lands on the upstream its database's route names, through a pool
// of that route's own.
func TestProxyRoutesByDatabase(t *testing.T) {
	ensureBeta(t)
	r := startRouted(t, func(c *Config) {
		c.Routes = []Route{
			{Database: "alpha", Upstream: upstreamURL(t, "route-alpha"), Pool: pooling.Config{MaxConns: 2}},
			{Database: "beta", Upstream: onDatabase(t, "route-beta", betaDatabase), Pool: pooling.Config{MaxConns: 3}},
		}
	})

	alpha := connect(t, r.url("alpha"))
	beta := connect(t, r.url("beta"))
	if got, err := alpha.value("SELECT current_database()"); err != nil || got != "postgres" {
		t.Fatalf("alpha's current_database() = %q (%v), want postgres", got, err)
	}
	if got, err := beta.value("SELECT current_database()"); err != nil || got != betaDatabase {
		t.Fatalf("beta's current_database() = %q (%v), want %s", got, err, betaDatabase)
	}

	stats := r.proxy.RouteStats()
	if len(stats) != 2 || stats[0].Stat.MaxConnections() != 2 || stats[1].Stat.MaxConnections() != 3 {
		t.Fatalf("RouteStats() = %+v, want alpha with 2 connections and beta with 3", stats)
	}
	if got := r.proxy.Stat().MaxConnections(); got != 5 {
		t.Errorf("Stat().MaxConnections() = %d, want both routes added together, 5", got)
	}
}

// A database no route serves is refused as PostgreSQL refuses one that does not
// exist, so a client reports the reason a person would look for.
func TestProxyRefusesADatabaseNoRouteServes(t *testing.T) {
	r := startRouted(t, func(c *Config) {
		c.Routes = []Route{{Database: "alpha", Upstream: upstreamURL(t, "route-alpha")}}
	})

	conn, err := dialClient(t.Context(), r.url("gamma"))
	if err == nil {
		conn.close()
		t.Fatal("a database no route serves was accepted")
	}
	if code := sqlState(err); code != "3D000" {
		t.Errorf("SQLSTATE = %q (%v), want 3D000", code, err)
	}
}

// Before routes, the proxy sent every client to Upstream whatever database it
// asked for. A config that still gives Upstream must keep doing exactly that.
func TestProxyUpstreamServesEveryDatabaseName(t *testing.T) {
	url := startProxy(t, pooling.Config{MaxConns: 2})
	other := strings.Replace(url, "/postgres?", "/whatever_the_app_says?", 1)
	conn := connect(t, other)
	if got, err := conn.value("SELECT current_database()"); err != nil || got != "postgres" {
		t.Fatalf("current_database() = %q (%v), want Upstream's own database", got, err)
	}
}

// Reload adds and removes routes without dropping a client. A client already on
// a route that goes keeps working until it leaves; the next one is refused; and
// the retired pool's backends close once nobody is on it.
func TestProxyReloadChangesRoutesWithoutDroppingClients(t *testing.T) {
	ensureBeta(t)
	alphaRoute := Route{Database: "alpha", Upstream: upstreamURL(t, "reload-alpha"), Pool: pooling.Config{MaxConns: 2}}
	betaRoute := Route{Database: "beta", Upstream: onDatabase(t, "reload-beta", betaDatabase), Pool: pooling.Config{MaxConns: 2}}
	r := startRouted(t, func(c *Config) { c.Routes = []Route{alphaRoute} })

	staying := connect(t, r.url("alpha"))
	if _, err := staying.value("SELECT 1"); err != nil {
		t.Fatalf("query before reload = %v", err)
	}

	next := r.config
	next.Routes = []Route{betaRoute}
	if err := r.proxy.Reload(next); err != nil {
		t.Fatalf("Reload() = %v", err)
	}

	if got, err := staying.value("SELECT current_database()"); err != nil || got != "postgres" {
		t.Fatalf("a client connected before the reload got %q (%v), want to keep working on alpha", got, err)
	}
	beta := connect(t, r.url("beta"))
	if got, err := beta.value("SELECT current_database()"); err != nil || got != betaDatabase {
		t.Fatalf("beta after reload = %q (%v)", got, err)
	}
	if conn, err := dialClient(t.Context(), r.url("alpha")); err == nil {
		conn.close()
		t.Fatal("a new client was routed to a route the reload removed")
	}

	staying.close()
	deadline := time.Now().Add(10 * time.Second)
	for backendsOf(t, "reload-alpha") > 0 {
		if time.Now().After(deadline) {
			t.Fatal("the removed route's backends were still open after its last client left")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// An unchanged route keeps its pool across a reload, and with it the backends
// already open: a reload that touches one route must not reconnect the rest.
func TestProxyReloadKeepsAnUnchangedRoutesConnections(t *testing.T) {
	ensureBeta(t)
	alphaRoute := Route{Database: "alpha", Upstream: upstreamURL(t, "keep-alpha"), Pool: pooling.Config{MaxConns: 2}}
	r := startRouted(t, func(c *Config) { c.Routes = []Route{alphaRoute} })
	before := r.proxy.routing.Load().lookup("alpha", proxyUser)

	next := r.config
	next.Routes = []Route{alphaRoute, {Database: "beta", Upstream: onDatabase(t, "keep-beta", betaDatabase)}}
	if err := r.proxy.Reload(next); err != nil {
		t.Fatalf("Reload() = %v", err)
	}
	if after := r.proxy.routing.Load().lookup("alpha", proxyUser); after != before {
		t.Fatal("an unchanged route was given a new pool by the reload")
	}
}

func TestProxyReloadRefusesWhatNeedsARestart(t *testing.T) {
	r := startRouted(t, func(c *Config) {
		c.Routes = []Route{{Database: "alpha", Upstream: upstreamURL(t, "refuse-alpha")}}
	})
	next := r.config
	next.Listen = "127.0.0.1:1"
	if err := r.proxy.Reload(next); err == nil {
		t.Fatal("Reload() changed the listen address, which needs a restart")
	}
}

// Clients that reach PgBouncer over its unix socket must reach the proxy the
// same way, at the same path, or replacing PgBouncer breaks them.
func TestProxyServesAUnixSocket(t *testing.T) {
	dir := t.TempDir()
	r := startRouted(t, func(c *Config) {
		c.ListenUnix = filepath.Join(dir, ".s.PGSQL.6432")
		c.Upstream = upstreamURL(t, "unix-client")
	})
	_ = r
	conn := connect(t, fmt.Sprintf("postgres://%s:%s@/postgres?host=%s&port=6432&sslmode=disable", proxyUser, proxyPassword, dir))
	if got, err := conn.number("SELECT 41 + 1"); err != nil || got != 42 {
		t.Fatalf("query over the unix socket = %d (%v), want 42", got, err)
	}
}

// A socket file left by a pooler that has stopped is taken over; one that is
// still answering is not, because taking it would silently cut its clients off.
func TestListenUnixReplacesOnlyADeadSocket(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".s.PGSQL.6432")

	alive, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("Listen() = %v", err)
	}
	if ln, err := listenUnix(path); err == nil {
		ln.Close()
		t.Fatal("listenUnix() took a socket another process is serving")
	}

	// Closing without unlinking leaves the file, as a killed process does.
	alive.(*net.UnixListener).SetUnlinkOnClose(false)
	alive.Close()
	ln, err := listenUnix(path)
	if err != nil {
		t.Fatalf("listenUnix() over a dead socket = %v", err)
	}
	ln.Close()

	plain := filepath.Join(dir, "not-a-socket")
	if err := os.WriteFile(plain, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if ln, err := listenUnix(plain); err == nil {
		ln.Close()
		t.Fatal("listenUnix() replaced a file that is not a socket")
	}
	if _, err := os.Stat(plain); err != nil {
		t.Fatalf("the file that is not a socket was removed: %v", err)
	}
}

// Close used to read whether the workers had started without any lock, while
// Serve was still starting them: a proxy closed straight after Serve began was a
// data race, and could leave its workers running.
func TestProxyCloseRacingServe(t *testing.T) {
	for range 20 {
		startRouted(t, func(c *Config) { c.Upstream = upstreamURL(t, "close-race") })
	}
}

// A reload that changes only a route's size moves the ceiling of the pool it
// has. Replacing the pool instead left every connected client on the old size
// and opened a second set of backends beside the first.
func TestProxyReloadResizesInPlace(t *testing.T) {
	route := Route{Database: "alpha", Upstream: upstreamURL(t, "resize-alpha"), Pool: pooling.Config{MaxConns: 2, MaxConnsLimit: 50}}
	r := startRouted(t, func(c *Config) { c.Routes = []Route{route} })
	before := r.proxy.routing.Load().lookup("alpha", proxyUser)

	grown := route
	grown.Pool.MaxConns = 6
	next := r.config
	next.Routes = []Route{grown}
	if err := r.proxy.Reload(next); err != nil {
		t.Fatalf("Reload() = %v", err)
	}
	after := r.proxy.routing.Load().lookup("alpha", proxyUser)
	if after != before {
		t.Fatal("a change of size replaced the pool")
	}
	if got := after.core.MaxConns(); got != 6 {
		t.Fatalf("MaxConns() = %d after the reload, want 6", got)
	}

	// Past the limit the engine was built with, it cannot be moved in place.
	tooBig := route
	tooBig.Pool.MaxConns = 80
	next.Routes = []Route{tooBig}
	if err := r.proxy.Reload(next); err != nil {
		t.Fatalf("Reload() = %v", err)
	}
	if r.proxy.routing.Load().lookup("alpha", proxyUser) == before {
		t.Fatal("a size past MaxConnsLimit was forced onto the old pool")
	}
}
