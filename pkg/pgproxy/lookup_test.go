// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// A ClientLogin route signs in to PostgreSQL with the keys its client proved to
// the proxy. The second exchange has to succeed with no password anywhere in
// it, and the server's signature has to be checked as strictly as with one.
func TestSCRAMSignsInWithAClientsKeys(t *testing.T) {
	v, err := deriveVerifier("correct horse", defaultSCRAMIterations)
	if err != nil {
		t.Fatal(err)
	}

	first := &scramServer{verifier: v}
	if err := scramRound(first, &scramClient{password: "correct horse"}); err != nil {
		t.Fatalf("login with the password = %v", err)
	}
	keys := &scramKeys{verifier: v, clientKey: first.clientKey}

	if err := scramRound(&scramServer{verifier: v}, &scramClient{keys: keys}); err != nil {
		t.Fatalf("login with the recovered keys = %v", err)
	}

	// The same role after a password change: a new salt, so the old keys are
	// no answer, and the client is refused rather than sent a wrong proof.
	changed, err := deriveVerifier("battery staple", defaultSCRAMIterations)
	if err != nil {
		t.Fatal(err)
	}
	if err := scramRound(&scramServer{verifier: changed}, &scramClient{keys: keys}); !errors.Is(err, errSCRAM) {
		t.Fatalf("login with keys for an old password = %v, want errSCRAM", err)
	}
}

// A failed proof must not leave a key behind that a later login could use.
func TestSCRAMKeepsNoKeyFromAFailedProof(t *testing.T) {
	v, err := deriveVerifier("right", defaultSCRAMIterations)
	if err != nil {
		t.Fatal(err)
	}
	server := &scramServer{verifier: v}
	if err := scramRound(server, &scramClient{password: "wrong"}); err == nil {
		t.Fatal("the wrong password was accepted")
	}
	if server.clientKey != nil {
		t.Fatal("a ClientKey was kept from a proof that failed")
	}
}

// scramRound runs one exchange between the proxy's two halves.
func scramRound(server *scramServer, client *scramClient) error {
	first, err := client.first()
	if err != nil {
		return err
	}
	challenge, err := server.challenge(first)
	if err != nil {
		return err
	}
	final, err := client.final(challenge)
	if err != nil {
		return err
	}
	signature, err := server.verify(final)
	if err != nil {
		return err
	}
	return client.verify(signature)
}

func TestLastColumn(t *testing.T) {
	row := func(columns ...*string) []byte {
		out := binary.BigEndian.AppendUint16(nil, uint16(len(columns)))
		for _, c := range columns {
			if c == nil {
				out = binary.BigEndian.AppendUint32(out, 0xFFFFFFFF)
				continue
			}
			out = binary.BigEndian.AppendUint32(out, uint32(len(*c)))
			out = append(out, *c...)
		}
		return out
	}
	name, secret := "app", "SCRAM-SHA-256$4096:c2FsdA==$a2V5:a2V5"

	cases := []struct {
		name string
		body []byte
		want string
		ok   bool
	}{
		{"the secret alone", row(&secret), secret, true},
		{"PgBouncer's name then secret", row(&name, &secret), secret, true},
		{"a NULL secret", row(&name, nil), "", false},
		{"no columns", row(), "", false},
		{"a length past the end", append(binary.BigEndian.AppendUint16(nil, 1), 0, 0, 0, 9, 'x'), "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := lastColumn(c.body)
			if got != c.want || ok != c.ok {
				t.Fatalf("lastColumn() = %q, %v; want %q, %v", got, ok, c.want, c.ok)
			}
		})
	}
}

func TestConfigValidatesLookup(t *testing.T) {
	cases := []struct {
		name   string
		config Config
		want   string
	}{
		{"no credentials at all", Config{Upstream: "postgres://u@h/db"}, "Userlist or AuthLookup"},
		{"AuthQuery without AuthLookup", Config{Upstream: "postgres://u@h/db", Userlist: "u.txt", AuthQuery: "SELECT 1"}, "AuthLookup"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := c.config.WithDefaults().Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error naming %q", err, c.want)
			}
		})
	}
	lookupOnly := Config{Upstream: "postgres://u@h/db", AuthLookup: "postgres://lookup@h/db"}
	if err := lookupOnly.WithDefaults().Validate(); err != nil {
		t.Fatalf("Validate() = %v for AuthLookup without a userlist", err)
	}
}

// Roles the lookup tests sign in as. Created with SCRAM, which PostgreSQL 14 and
// later use by default.
const (
	lookupRole     = "pgproxy_lookup_app"
	lookupPassword = "lookup-first-password"
	md5Role        = "pgproxy_lookup_md5"
)

// lookupRoles creates the roles and drops them when the test ends.
func lookupRoles(t *testing.T) {
	t.Helper()
	admin := connect(t, upstreamURL(t, observerName))
	for _, sql := range []string{
		"DROP ROLE IF EXISTS " + lookupRole,
		"DROP ROLE IF EXISTS " + md5Role,
		"SET password_encryption = 'scram-sha-256'",
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", lookupRole, lookupPassword),
		"SET password_encryption = 'md5'",
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD 'md5-password'", md5Role),
		"RESET password_encryption",
	} {
		if _, err := admin.simple(sql); err != nil {
			t.Fatalf("%s = %v", sql, err)
		}
	}
	url := upstreamURL(t, observerName)
	t.Cleanup(func() {
		// The test's own context is already cancelled by the time this runs.
		cleanup, err := dialClient(context.Background(), url)
		if err != nil {
			return
		}
		defer cleanup.close()
		_, _ = cleanup.simple("DROP ROLE IF EXISTS " + lookupRole)
		_, _ = cleanup.simple("DROP ROLE IF EXISTS " + md5Role)
	})
}

// clientURL is a connection string for a user on a proxy.
func clientURL(r *routedProxy, user, password, database string) string {
	return fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=disable", user, password, r.proxy.Addr(), database)
}

// A role the userlist does not name is checked against PostgreSQL, and with
// ClientLogin reaches the server as itself — with no password of its stored
// anywhere in the proxy.
func TestProxyLooksUpAndSignsInAsTheClient(t *testing.T) {
	lookupRoles(t)
	r := startRouted(t, func(c *Config) {
		c.AuthLookup = upstreamURL(t, "lookup")
		c.Routes = []Route{{Database: "postgres", Upstream: upstreamURL(t, "client-login"), ClientLogin: true}}
	})

	conn := connect(t, clientURL(r, lookupRole, lookupPassword, "postgres"))
	if got, err := conn.value("SELECT current_user"); err != nil || got != lookupRole {
		t.Fatalf("current_user = %q (%v), want the client's own role", got, err)
	}

	stats := r.proxy.RouteStats()
	if len(stats) != 1 || stats[0].User != lookupRole {
		t.Fatalf("RouteStats() = %+v, want one pool, for %s", stats, lookupRole)
	}
}

// The point of looking credentials up: a password changed in PostgreSQL works
// at the next login, and the old one stops working, with no reload — and the
// backends of the new login sign in with the new password's keys.
func TestProxyFollowsAPasswordChange(t *testing.T) {
	lookupRoles(t)
	r := startRouted(t, func(c *Config) {
		c.AuthLookup = upstreamURL(t, "lookup")
		c.Routes = []Route{{Database: "postgres", Upstream: upstreamURL(t, "client-login"), ClientLogin: true}}
	})
	before := connect(t, clientURL(r, lookupRole, lookupPassword, "postgres"))
	if _, err := before.value("SELECT 1"); err != nil {
		t.Fatal(err)
	}

	admin := connect(t, upstreamURL(t, observerName))
	if _, err := admin.simple(fmt.Sprintf("ALTER ROLE %s PASSWORD 'lookup-second-password'", lookupRole)); err != nil {
		t.Fatal(err)
	}
	// Backends opened under the old password would still work, so close them
	// to make the next query dial with the new keys.
	if _, err := admin.simple(fmt.Sprintf("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '%s'", lookupRole)); err != nil {
		t.Fatal(err)
	}

	if conn, err := dialClient(t.Context(), clientURL(r, lookupRole, lookupPassword, "postgres")); err == nil {
		conn.close()
		t.Fatal("the old password still signed in after it was changed")
	}
	after := connect(t, clientURL(r, lookupRole, "lookup-second-password", "postgres"))
	if got, err := after.value("SELECT current_user"); err != nil || got != lookupRole {
		t.Fatalf("after the change, current_user = %q (%v)", got, err)
	}
}

// Every way of not having a usable verifier is the same refusal, so none of
// them tells a stranger which names exist.
func TestProxyRefusesWhatTheLookupCannotCheck(t *testing.T) {
	lookupRoles(t)
	r := startRouted(t, func(c *Config) {
		c.AuthLookup = upstreamURL(t, "lookup")
		c.Routes = []Route{{Database: "postgres", Upstream: upstreamURL(t, "client-login"), ClientLogin: true}}
	})

	cases := []struct{ name, user, password string }{
		{"the wrong password", lookupRole, "not-it"},
		{"a role with an md5 password", md5Role, "md5-password"},
		{"a role that does not exist", "pgproxy_nobody", "anything"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn, err := dialClient(t.Context(), clientURL(r, c.user, c.password, "postgres"))
			if err == nil {
				conn.close()
				t.Fatal("signed in")
			}
			if code := sqlState(err); code != "28P01" {
				t.Fatalf("SQLSTATE = %q (%v), want 28P01", code, err)
			}
		})
	}
}

// The userlist is asked first, and a client in it keeps reaching the server as
// the route's own user on a route without ClientLogin.
func TestProxyAsksTheUserlistFirst(t *testing.T) {
	lookupRoles(t)
	r := startRouted(t, func(c *Config) {
		c.AuthLookup = upstreamURL(t, "lookup")
		c.Upstream = upstreamURL(t, "shared-login")
	})

	listed := connect(t, r.url("postgres"))
	shared, err := listed.value("SELECT current_user")
	if err != nil {
		t.Fatal(err)
	}
	looked := connect(t, clientURL(r, lookupRole, lookupPassword, "postgres"))
	if got, err := looked.value("SELECT current_user"); err != nil || got != shared {
		t.Fatalf("a looked-up client on a shared route ran as %q (%v), want the route's own %q", got, err, shared)
	}
}

// A lookup role that may not read what AuthQuery reads fails every lookup,
// and every lookup must fail closed.
func TestProxyRefusesWhenTheLookupFails(t *testing.T) {
	lookupRoles(t)
	r := startRouted(t, func(c *Config) {
		c.AuthLookup = upstreamURL(t, "lookup")
		c.AuthQuery = "SELECT rolpassword FROM pgproxy_no_such_table WHERE rolname = $1"
		c.Upstream = upstreamURL(t, "shared-login")
	})
	if conn, err := dialClient(t.Context(), clientURL(r, lookupRole, lookupPassword, "postgres")); err == nil {
		conn.close()
		t.Fatal("signed in although the lookup query fails")
	}
	// The connection kept for lookups is still usable after a server error.
	if got := r.proxy.lookup.Load(); got == nil || got.conn == nil {
		t.Fatal("a server error closed the lookup connection")
	}
}

// A ClientLogin route's per-user pools are retired with it: a reload that
// removes the route leaves the connected client working, and closes that
// user's backends once it leaves.
func TestProxyReloadRetiresAClientLoginRoutesPools(t *testing.T) {
	lookupRoles(t)
	r := startRouted(t, func(c *Config) {
		c.AuthLookup = upstreamURL(t, "lookup")
		c.Routes = []Route{{Database: "postgres", Upstream: upstreamURL(t, "client-login-reload"), ClientLogin: true}}
	})
	staying := connect(t, clientURL(r, lookupRole, lookupPassword, "postgres"))
	if _, err := staying.value("SELECT 1"); err != nil {
		t.Fatal(err)
	}

	next := r.config
	next.Routes = []Route{{Database: "other", Upstream: upstreamURL(t, "client-login-other")}}
	if err := r.proxy.Reload(next); err != nil {
		t.Fatalf("Reload() = %v", err)
	}
	if got, err := staying.value("SELECT current_user"); err != nil || got != lookupRole {
		t.Fatalf("the connected client after the reload got %q (%v)", got, err)
	}

	staying.close()
	deadline := time.Now().Add(10 * time.Second)
	for backendsOf(t, "client-login-reload") > 0 {
		if time.Now().After(deadline) {
			t.Fatal("the retired route's per-user backends stayed open")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
