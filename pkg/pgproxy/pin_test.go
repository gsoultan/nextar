// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/nextar/pkg/pooling"
)

// These need a real PostgreSQL, like proxy_test.go: what is being proved is
// that session state stays with its client, which only a server can show.

func pinningProxy(t *testing.T, maxConns int32, pinning Pinning) (*Proxy, string) {
	t.Helper()
	return startProxyHandle(t, func(c *Config) {
		c.Pool = pooling.Config{MaxConns: maxConns}
		c.Pinning = pinning
	})
}

// waitPinned waits for the proxy to report n pinned clients. An unpin
// happens at the boundary after the clearing statement, which the client has
// already been answered at.
func waitPinned(t *testing.T, p *Proxy, n int) []PinnedClient {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := p.Pinned()
		if len(got) == n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("pinned clients: %+v, want %d", got, n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// busy runs queries on other clients so that, were the pinned client's
// backend handed on, another client would have used it.
func busy(t *testing.T, url string, clients int) {
	t.Helper()
	for range clients {
		c := connect(t, url)
		for range 5 {
			if _, err := c.simple("SELECT pg_backend_pid()"); err != nil {
				t.Fatalf("a busy client's query: %v", err)
			}
		}
		c.close()
	}
}

// Flyway and Liquibase hold a session-level advisory lock across many
// transactions. Before pinning, the unlock ran on whichever backend the next
// transaction landed on, failed, and the lock stayed on a backend that some
// other client was now using.
func TestPinningKeepsAnAdvisoryLockWithItsClient(t *testing.T) {
	p, url := pinningProxy(t, 3, Pinning{})
	migrate := connect(t, url)

	if got, err := migrate.value("SELECT pg_try_advisory_lock($1)::text", 424242); err != nil || got != "true" {
		t.Fatalf("pg_try_advisory_lock = %q, %v", got, err)
	}
	pid, err := migrate.value("SELECT pg_backend_pid()")
	if err != nil {
		t.Fatal(err)
	}
	pinned := waitPinned(t, p, 1)
	if !slices.Contains(pinned[0].Reasons, "advisory lock") || pinned[0].User != proxyUser || pinned[0].Address == "" {
		t.Errorf("pinned: %+v", pinned[0])
	}
	if got := pinned[0].BackendPID; got == 0 {
		t.Error("no backend pid reported")
	}

	busy(t, url, 4)
	if again, _ := migrate.value("SELECT pg_backend_pid()"); again != pid {
		t.Errorf("the pinned client moved from backend %s to %s", pid, again)
	}
	if got, err := migrate.value("SELECT pg_advisory_unlock($1)::text", 424242); err != nil || got != "true" {
		t.Fatalf("pg_advisory_unlock = %q, %v: the lock was not on the client's backend", got, err)
	}
	waitPinned(t, p, 0)
}

// A pinned client gets its notifications, between transactions too.
func TestPinningDeliversNotifications(t *testing.T) {
	p, url := pinningProxy(t, 3, Pinning{})
	listener := connect(t, url)
	if _, err := listener.simple("LISTEN pgproxy_pin_test"); err != nil {
		t.Fatal(err)
	}
	if got := waitPinned(t, p, 1); !slices.Contains(got[0].Reasons, "LISTEN pgproxy_pin_test") {
		t.Errorf("reasons: %q", got[0].Reasons)
	}
	busy(t, url, 2)

	sender := connect(t, url)
	if _, err := sender.simple("NOTIFY pgproxy_pin_test, 'hello'"); err != nil {
		t.Fatal(err)
	}
	for {
		kind, body, err := listener.receive()
		if err != nil {
			t.Fatalf("waiting for the notification: %v", err)
		}
		if kind == msgNotificationResponse {
			if !strings.Contains(string(body), "hello") {
				t.Errorf("notification: %q", body)
			}
			break
		}
	}
	if _, err := listener.simple("UNLISTEN *"); err != nil {
		t.Fatal(err)
	}
	waitPinned(t, p, 0)
}

// A SET stays with the client that made it, and no other client sees it.
func TestPinningKeepsASettingFromOtherClients(t *testing.T) {
	p, url := pinningProxy(t, 2, Pinning{})
	setter := connect(t, url)
	if _, err := setter.simple("SET application_name = 'pinned-setter'"); err != nil {
		t.Fatal(err)
	}
	waitPinned(t, p, 1)

	other := connect(t, url)
	for range 5 {
		if got, _ := other.value("SHOW application_name"); got == "pinned-setter" {
			t.Fatal("another client saw the pinned client's SET")
		}
	}
	if got, _ := setter.value("SHOW application_name"); got != "pinned-setter" {
		t.Errorf("the setter's own setting is %q", got)
	}
	if _, err := setter.simple("RESET ALL"); err != nil {
		t.Fatal(err)
	}
	waitPinned(t, p, 0)
}

// At the cap a statement that would pin is refused before it runs, with
// 53300, and the client goes on. In a transaction the refusal fails it, as
// any error would.
func TestPinningRefusesPastTheCap(t *testing.T) {
	p, url := pinningProxy(t, 2, Pinning{MaxPinned: 1})
	holder := connect(t, url)
	if _, err := holder.simple("SELECT pg_advisory_lock(1)"); err != nil {
		t.Fatal(err)
	}
	waitPinned(t, p, 1)

	late := connect(t, url)
	if _, err := late.simple("SELECT pg_advisory_lock(2)"); sqlState(err) != "53300" {
		t.Fatalf("a pin past the cap over the simple protocol: %v", err)
	}
	if _, err := late.query("SELECT pg_advisory_lock($1)", 2); sqlState(err) != "53300" {
		t.Fatalf("a pin past the cap over the extended protocol: %v", err)
	}
	if got, err := late.value("SELECT 7::text"); err != nil || got != "7" {
		t.Fatalf("the refused client's next query = %q, %v", got, err)
	}
	if _, err := late.simple("BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := late.simple("LISTEN refused"); sqlState(err) != "53300" {
		t.Fatalf("a pin in a transaction: %v", err)
	}
	if _, err := late.simple("SELECT 1"); sqlState(err) != "25P02" {
		t.Fatalf("after a refusal in a transaction: %v, want the transaction failed (25P02)", err)
	}
	if _, err := late.simple("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if n := waitPinned(t, p, 1); n[0].User != proxyUser {
		t.Errorf("pinned: %+v", n)
	}
	stats := p.RouteStats()
	if stats[0].Pinned != 1 || stats[0].MaxPinned != 1 || stats[0].PinsRefused != 3 {
		t.Errorf("route stats: %+v", stats[0])
	}
}

// A client that leaves pinned leaves nothing behind: its lock, its listen
// and its setting are gone before the next client has the connection. With
// one connection, the next client has that very one.
func TestPinningResetsTheConnectionAClientLeftPinned(t *testing.T) {
	p, url := pinningProxy(t, 1, Pinning{})
	gone := connect(t, url)
	for _, sql := range []string{"SELECT pg_advisory_lock(99)", "LISTEN left_behind", "SET search_path TO pg_catalog", "CREATE TEMP TABLE left_behind (id int)"} {
		if _, err := gone.simple(sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	pid, _ := gone.value("SELECT pg_backend_pid()")
	gone.close()
	waitPinned(t, p, 0)

	next := connect(t, url)
	if again, _ := next.value("SELECT pg_backend_pid()"); again != pid {
		t.Fatalf("the next client is on backend %s, not %s: the test proves nothing", again, pid)
	}
	left, err := next.value(probeSQL)
	if err != nil || left != "0" {
		t.Fatalf("session state on the connection after its pinned client left: %q, %v", left, err)
	}
	if got, err := next.value("SELECT pg_try_advisory_lock(99)::text"); err != nil || got != "true" {
		t.Fatalf("the departed client's lock: %q, %v", got, err)
	}
}

// What the reading cannot see is pinned by rule: here, a client by its
// application_name, from its first statement, and never unpinned.
func TestPinningAlwaysPinsByRule(t *testing.T) {
	p, url := pinningProxy(t, 3, Pinning{Always: []SessionRule{{ApplicationName: "flyway*"}}})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	flyway, err := dialClient(ctx, url, [2]string{"application_name", "flyway-11"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(flyway.close)

	pid, err := flyway.value("SELECT pg_backend_pid()")
	if err != nil {
		t.Fatal(err)
	}
	got := waitPinned(t, p, 1)
	if !slices.Equal(got[0].Reasons, []string{"always: flyway*"}) || got[0].ApplicationName != "flyway-11" {
		t.Errorf("pinned: %+v", got[0])
	}
	busy(t, url, 3)
	if _, err := flyway.simple("RESET ALL"); err != nil {
		t.Fatal(err)
	}
	if again, _ := flyway.value("SELECT pg_backend_pid()"); again != pid {
		t.Errorf("a client pinned by rule moved from %s to %s", pid, again)
	}
	waitPinned(t, p, 1)

	plain := connect(t, url)
	if _, err := plain.simple("SELECT 1"); err != nil {
		t.Fatal(err)
	}
	waitPinned(t, p, 1)
}

// With Pinning off the pool is transaction mode only, as it always was.
func TestPinningOff(t *testing.T) {
	p, url := pinningProxy(t, 2, Pinning{Off: true})
	c := connect(t, url)
	if _, err := c.simple("SELECT pg_advisory_lock(5); SELECT pg_advisory_unlock_all()"); err != nil {
		t.Fatal(err)
	}
	if got := p.Pinned(); len(got) != 0 {
		t.Fatalf("pinned with pinning off: %+v", got)
	}
}

// A Reload changes the pinning of a running pool, without a new pool.
func TestPinningChangesOnReload(t *testing.T) {
	p, url := pinningProxy(t, 2, Pinning{Off: true})
	next := p.config
	next.Pinning = Pinning{}
	if err := p.Reload(next); err != nil {
		t.Fatal(err)
	}
	c := connect(t, url)
	if _, err := c.simple("LISTEN after_reload"); err != nil {
		t.Fatal(err)
	}
	waitPinned(t, p, 1)
}

func TestPinningValidates(t *testing.T) {
	for _, bad := range []Pinning{
		{MaxPinned: -1},
		{Always: []SessionRule{{}}},
		{Always: []SessionRule{{ApplicationName: "fly*way"}}},
	} {
		if bad.validate() == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
	cases := []struct {
		pinning  Pinning
		maxConns int32
		want     int32
	}{
		{Pinning{}, 20, 5},
		{Pinning{}, 2, 1},
		{Pinning{}, 1, 1},
		{Pinning{MaxPinned: 50}, 20, 19},
		{Pinning{MaxPinned: 3}, 20, 3},
	}
	for _, c := range cases {
		if got := c.pinning.limit(c.maxConns); got != c.want {
			t.Errorf("%+v.limit(%d) = %d, want %d", c.pinning, c.maxConns, got, c.want)
		}
	}
	rule := SessionRule{User: "migrate", ApplicationName: "liquibase*"}
	if !rule.matches("migrate", "liquibase-4") || rule.matches("app", "liquibase-4") || rule.matches("migrate", "psql") {
		t.Error("rule matching")
	}
}
