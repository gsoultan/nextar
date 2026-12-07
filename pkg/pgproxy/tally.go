// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import "sync/atomic"

// tally counts Traffic as it is relayed. A session adds to it from whichever
// worker is serving it, so the counts are atomic; a read sees each at some
// moment of its own, as two reads of a pool's Stat would.
type tally struct {
	transactions atomic.Int64
	queries      atomic.Int64
}

// answered counts one ReadyForQuery carrying a transaction status.
func (t *tally) answered(status byte) {
	t.queries.Add(1)
	if status == txIdle {
		t.transactions.Add(1)
	}
}

// read is the counts so far.
func (t *tally) read() Traffic {
	return Traffic{Transactions: t.transactions.Load(), Queries: t.queries.Load()}
}
