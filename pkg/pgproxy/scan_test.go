// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"slices"
	"testing"
)

func TestScannerFindsSessionState(t *testing.T) {
	cases := []struct {
		sql    string
		pins   []string
		clears bool
	}{
		// What pins.
		{"SELECT pg_advisory_lock(42)", []string{"advisory lock"}, false},
		{"select pg_catalog.pg_try_advisory_lock($1)", []string{"advisory lock"}, false},
		{"SELECT pg_advisory_lock_shared (1, 2)", []string{"advisory lock"}, false},
		{"LISTEN orders", []string{"LISTEN orders"}, false},
		{`LISTEN "Orders"`, []string{"LISTEN Orders"}, false},
		{"SET search_path TO app, public", []string{"SET search_path"}, false},
		{"set session timezone = 'UTC'", []string{"SET timezone"}, false},
		{"SET ROLE reporting", []string{"SET ROLE"}, false},
		{"SET SESSION AUTHORIZATION bob", []string{"SET SESSION AUTHORIZATION"}, false},
		{"SELECT set_config('search_path', 'app', false)", []string{"set_config"}, true},
		{"CREATE TEMP TABLE t (id int)", []string{"temporary table"}, false},
		{"CREATE GLOBAL TEMPORARY TABLE t (id int)", []string{"temporary table"}, false},
		{"CREATE OR REPLACE TEMP VIEW v AS SELECT 1", []string{"temporary table"}, false},
		{"SELECT * INTO TEMP t FROM orders", []string{"temporary table"}, false},
		{"DECLARE c CURSOR WITH HOLD FOR SELECT 1", []string{"cursor WITH HOLD"}, false},
		{"PREPARE q (int) AS SELECT $1", []string{"PREPARE q"}, false},
		{"SELECT 1; SET search_path = app; SELECT pg_advisory_lock(1)", []string{"SET search_path", "advisory lock"}, false},

		// What lasts only to the transaction's end, which transaction mode
		// already waits for.
		{"SET LOCAL search_path TO app", nil, false},
		{"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", nil, false},
		{"SET CONSTRAINTS ALL DEFERRED", nil, false},
		{"SELECT pg_advisory_xact_lock(42)", nil, false},
		{"PREPARE TRANSACTION 'tx1'", nil, false},
		{"DECLARE c CURSOR FOR SELECT 1", nil, false},
		{"CREATE TABLE t (id int)", nil, false},
		{"SELECT 1", nil, false},

		// What may clear it.
		{"SELECT pg_advisory_unlock(42)", nil, true},
		{"SELECT pg_advisory_unlock_all()", nil, true},
		{"UNLISTEN *", nil, true},
		{"RESET ALL", nil, true},
		{"DISCARD ALL", nil, true},
		{"CLOSE ALL", nil, true},
		{"DEALLOCATE ALL", nil, true},
		{"DROP TABLE t", nil, true},
		{"SET search_path TO DEFAULT", []string{"SET search_path"}, true},

		// Never inside a comment, a string, a quoted identifier or a
		// dollar-quoted body.
		{"SELECT 'pg_advisory_lock(1)'", nil, false},
		{"SELECT E'it\\'s pg_advisory_lock(1)'", nil, false},
		{"SELECT 'it''s; SET search_path = x'", nil, false},
		{"SELECT 1 -- pg_advisory_lock(1)\n", nil, false},
		{"SELECT 1 /* outer /* SET x = 1; */ pg_advisory_lock(1) */", nil, false},
		{`SELECT "pg_advisory_lock"`, nil, false},
		{"SELECT $$ LISTEN x $$", nil, false},
		{"SELECT $body$ SET x = 1; $notyet$ $body$", nil, false},
		{"DO $$ BEGIN PERFORM pg_advisory_lock(1); END $$", nil, false},

		// A parameter is not a dollar quote.
		{"SELECT $1, pg_advisory_lock($2)", []string{"advisory lock"}, false},
		// A minus and a slash that begin no comment.
		{"SELECT 4-1, 4/2; LISTEN x", []string{"LISTEN x"}, false},
	}
	for _, c := range cases {
		t.Run(c.sql, func(t *testing.T) {
			got := scanSQL([]byte(c.sql))
			if !slices.Equal(got.pins, c.pins) || got.clears != c.clears {
				t.Fatalf("scanSQL(%q) = pins %q, clears %v; want pins %q, clears %v", c.sql, got.pins, got.clears, c.pins, c.clears)
			}
		})
	}
}

// A query too large to hold whole is scanned as it passes, in whatever
// pieces it arrives in; a piece boundary inside a comment, a string, a dollar
// quote or a word must not change what is found.
func TestScannerKeepsItsPlaceAcrossPieces(t *testing.T) {
	sqls := []string{
		"SELECT 1 /* x */; SELECT $tag$ ; LISTEN no $tag$, 'a''b'; SELECT pg_catalog.pg_advisory_lock(7) -- c\n; SET search_path = app",
		"SELECT E'\\'' , \"q\"\"x\" ; DECLARE c CURSOR WITH HOLD FOR SELECT 1",
	}
	for _, sql := range sqls {
		want := scanSQL([]byte(sql))
		for size := 1; size <= 7; size++ {
			var s scanner
			for i := 0; i < len(sql); i += size {
				s.feed([]byte(sql[i:min(i+size, len(sql))]))
			}
			got := s.finish()
			if !slices.Equal(got.pins, want.pins) || got.clears != want.clears {
				t.Fatalf("in pieces of %d: %+v, whole: %+v", size, got, want)
			}
		}
	}
}

// A scanner is reused for the next message once finished.
func TestScannerStartsAfreshAfterFinish(t *testing.T) {
	var s scanner
	s.feed([]byte("SELECT '"))
	s.finish()
	s.feed([]byte("LISTEN x"))
	if got := s.finish(); !slices.Equal(got.pins, []string{"LISTEN x"}) {
		t.Fatalf("after an unterminated string: %+v", got)
	}
}

// What reading costs a query that pins nothing, which is nearly every query:
// it is paid on every Query and Parse while Pinning is on.
func BenchmarkScanSQL(b *testing.B) {
	sql := []byte("SELECT o.id, o.total, c.name FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.id = $1 AND o.status = 'open' -- by id")
	b.SetBytes(int64(len(sql)))
	b.ReportAllocs()
	for b.Loop() {
		scanSQL(sql)
	}
}
