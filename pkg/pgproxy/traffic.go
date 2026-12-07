// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

// Traffic is the work a Proxy, or one of its routes, has relayed since it
// started. Both counts only grow, so a monitor that reads them twice has a
// rate: the difference over the time between the reads.
//
// They are counted from the server's side, at each ReadyForQuery a server
// connection sends back to a client, which is where PgBouncer counts its
// own. A statement the proxy refused on its own, without a server seeing it,
// is in neither.
type Traffic struct {
	// Transactions is how many times a server connection came back idle
	// for a client: an autocommit statement is one, and so is everything
	// from a BEGIN to its COMMIT or ROLLBACK.
	Transactions int64
	// Queries is the requests answered: each Query, each Sync that ends an
	// extended-protocol batch, and each FunctionCall.
	Queries int64
}
