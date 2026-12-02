// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"strings"
	"testing"
)

func TestRoutingLookup(t *testing.T) {
	alpha, alphaReports, anyDB := &pool{}, &pool{}, &pool{}
	table := &routing{byKey: map[routeKey]*pool{}}
	table.add(routeKey{database: "alpha"}, alpha)
	table.add(routeKey{database: "alpha", user: "reports"}, alphaReports)

	cases := []struct {
		name, database, user string
		want                 *pool
	}{
		{"the database's route", "alpha", "app", alpha},
		{"the route for that database and user", "alpha", "reports", alphaReports},
		{"no route and no AnyDatabase", "beta", "app", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := table.lookup(c.database, c.user); got != c.want {
				t.Fatalf("lookup(%q, %q) = %p, want %p", c.database, c.user, got, c.want)
			}
		})
	}

	table.add(routeKey{database: AnyDatabase}, anyDB)
	if got := table.lookup("beta", "app"); got != anyDB {
		t.Fatal("a database with no route of its own did not fall to AnyDatabase")
	}
	if got := table.lookup("alpha", "app"); got != alpha {
		t.Fatal("AnyDatabase took a client whose database has a route")
	}
}

func TestConfigValidatesRoutes(t *testing.T) {
	route := Route{Database: "alpha", Upstream: "postgres://u@h/alpha"}
	cases := []struct {
		name   string
		config Config
		want   string
	}{
		{"neither Upstream nor Routes", Config{}, "is required"},
		{"both", Config{Upstream: "postgres://u@h/db", Routes: []Route{route}}, "not both"},
		{"a route without a database", Config{Routes: []Route{{Upstream: route.Upstream}}}, "needs a Database"},
		{"a route without an upstream", Config{Routes: []Route{{Database: "alpha"}}}, "needs an Upstream"},
		{"two routes for one database and user", Config{Routes: []Route{route, route}}, "two routes"},
		{"AnyDatabase for one user", Config{Routes: []Route{{Database: AnyDatabase, User: "app", Upstream: route.Upstream}}}, "cannot be limited"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.config.Userlist = "users.txt"
			err := c.config.WithDefaults().Validate()
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error saying %q", err, c.want)
			}
		})
	}

	ok := Config{Userlist: "users.txt", Routes: []Route{route, {Database: "alpha", User: "reports", Upstream: route.Upstream}}}
	if err := ok.WithDefaults().Validate(); err != nil {
		t.Fatalf("Validate() = %v for a route per database and one per user", err)
	}
}

// What Reload may change is the routes and the userlist; everything else is a
// listener or a limit the running proxy was built around.
func TestSameListeners(t *testing.T) {
	base := Config{Listen: "127.0.0.1:6432", Upstream: "postgres://u@h/db", Userlist: "a.txt"}
	reroute := base
	reroute.Upstream, reroute.Userlist = "", "b.txt"
	reroute.Routes = []Route{{Database: "x", Upstream: "postgres://u@h/x"}}
	if !base.sameListeners(reroute) {
		t.Error("changing the routes and the userlist was taken for a change that needs a restart")
	}
	moved := base
	moved.Listen = "127.0.0.1:6433"
	if base.sameListeners(moved) {
		t.Error("changing the listen address was allowed without a restart")
	}
}

// A pool retired while a session is still counted in stays open for it, and the
// session that finds it retired as it enters is turned back to look again.
func TestPoolRetiresOnlyWhenEmpty(t *testing.T) {
	p := &Proxy{live: map[*pool]struct{}{}}
	pl := &pool{proxy: p}
	if !pl.enter() {
		t.Fatal("enter() on a routed pool = false")
	}
	pl.retired.Store(true)
	if pl.enter() {
		t.Fatal("enter() on a retired pool = true")
	}
	if got := pl.sessions.Load(); got != 1 {
		t.Fatalf("sessions = %d after a refused enter, want the one already in", got)
	}
}
