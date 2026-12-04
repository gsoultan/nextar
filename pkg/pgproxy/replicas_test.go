// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"net/url"
	"os"
	"testing"

	"github.com/gsoultan/nextar/pkg/pooling"
)

// These need a primary and a streaming replica of it:
//
//	DATABASE_URL='postgres://…@primary/postgres' DATABASE_REPLICA_URL='postgres://…@replica/postgres' go test ./...

// replicaAddress is the replica's host:port, or a skip.
func replicaAddress(t *testing.T) string {
	t.Helper()
	value := os.Getenv("DATABASE_REPLICA_URL")
	if value == "" {
		t.Skip("DATABASE_REPLICA_URL not set")
	}
	parsed, err := url.Parse(value)
	if err != nil {
		t.Fatalf("DATABASE_REPLICA_URL: %v", err)
	}
	return parsed.Host
}

// primaryAddress is DATABASE_URL's host:port.
func primaryAddress(t *testing.T) string {
	t.Helper()
	parsed, err := url.Parse(upstreamURL(t, appName))
	if err != nil {
		t.Fatalf("DATABASE_URL: %v", err)
	}
	return parsed.Host
}

// onHost is an upstream URL for the same login at another server.
func onHost(t *testing.T, name, address string) string {
	t.Helper()
	parsed, err := url.Parse(upstreamURL(t, name))
	if err != nil {
		t.Fatalf("url.Parse() = %v", err)
	}
	parsed.Host = address
	return parsed.String()
}

// One listener, two names for one database: writes go to the primary even
// when the replica is listed first, and reads go to the replica, each through
// a pool of its own, with every client connected to the proxy alone.
func TestProxyRoutesWritesToThePrimaryAndReadsToReplicas(t *testing.T) {
	replica := replicaAddress(t)
	primary := primaryAddress(t)
	r := startRouted(t, func(c *Config) {
		c.Routes = []Route{
			{Database: "shop", Upstream: onHost(t, "route-shop", replica), Hosts: []string{primary},
				Target: TargetPrimary, Pool: pooling.Config{MaxConns: 2}},
			{Database: "shop_ro", Upstream: onHost(t, "route-shop-ro", primary), Hosts: []string{replica},
				Target: TargetStandby, Pool: pooling.Config{MaxConns: 2}},
		}
	})

	writer := connect(t, r.url("shop"))
	reader := connect(t, r.url("shop_ro"))
	if got, err := writer.value("SELECT pg_is_in_recovery()::text"); err != nil || got != "false" {
		t.Fatalf("shop is in recovery = %q (%v), want the primary", got, err)
	}
	if got, err := reader.value("SELECT pg_is_in_recovery()::text"); err != nil || got != "true" {
		t.Fatalf("shop_ro is in recovery = %q (%v), want a replica", got, err)
	}
	// Assigning a transaction id is a write: a standby refuses it.
	if _, err := writer.value("SELECT txid_current()::text"); err != nil {
		t.Fatalf("a write through shop failed: %v", err)
	}
	if _, err := reader.value("SELECT txid_current()::text"); err == nil {
		t.Fatal("a write through shop_ro reached a primary")
	}

	stats := r.proxy.RouteStats()
	if len(stats) != 2 || len(stats[0].Hosts) != 2 {
		t.Fatalf("RouteStats() = %+v, want two routes of two servers each", stats)
	}
	for _, h := range stats[0].Hosts {
		want := "standby"
		if h.Address == primary {
			want = "primary"
		}
		if h.Role != want && h.Role != "" {
			t.Errorf("%s reported as %q, want %q", h.Address, h.Role, want)
		}
	}
}
