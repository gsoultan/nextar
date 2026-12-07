// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"testing"

	"github.com/gsoultan/nextar/pkg/pooling"
)

// A monitor charting a pooler's transactions and queries per second reads
// Traffic twice and divides. Before Traffic the only count a Proxy kept was
// its pools' acquires, which is neither: a transaction holds one connection
// however many statements it runs, and an idle-in-transaction client none
// at all between them, so a program moving from PgBouncer had no figure to
// set beside PgBouncer's xact_count and query_count.
func TestProxyCountsTransactionsAndQueries(t *testing.T) {
	proxy, url := startProxyHandle(t, func(c *Config) { c.Pool = pooling.Config{MaxConns: 2} })
	conn := connect(t, url)
	before := proxy.Traffic()

	steps := []struct {
		name string
		run  func() error
	}{
		{"an autocommit simple query", func() error { _, err := conn.simple("SELECT 1"); return err }},
		{"an autocommit extended query", func() error { _, err := conn.number("SELECT $1::int", 7); return err }},
		{"BEGIN", func() error { _, err := conn.simple("BEGIN"); return err }},
		{"a statement in the transaction", func() error { _, err := conn.simple("SELECT 2"); return err }},
		{"another, extended", func() error { _, err := conn.number("SELECT $1::int", 8); return err }},
		{"COMMIT", func() error { _, err := conn.simple("COMMIT"); return err }},
	}
	for _, step := range steps {
		if err := step.run(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
	}

	got := proxy.Traffic()
	// Two autocommit statements and one transaction of four requests.
	want := Traffic{Transactions: before.Transactions + 3, Queries: before.Queries + 6}
	if got != want {
		t.Errorf("Traffic() = %+v, want %+v", got, want)
	}
	stats := proxy.RouteStats()
	if len(stats) != 1 || stats[0].Traffic != got {
		t.Errorf("RouteStats()[0].Traffic = %+v, want the proxy's %+v", stats, got)
	}
}
