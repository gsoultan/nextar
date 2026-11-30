// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package pgproxy is a PostgreSQL connection pooler, as a library: a Proxy
// accepts PostgreSQL clients and runs their transactions on a bounded pool of
// real server connections, the same pooling.Core every gpool vendor runs on.
//
// An in-process pool cannot bound connections across separate applications:
// forty services holding twenty-five connections each still open a thousand.
// A Proxy can, because every application connects to it. It does transaction
// pooling with SCRAM-SHA-256 on both sides, passes replication clients
// through on connections of their own, and keeps named prepared statements
// working as a client moves between server connections.
//
// It is a library, as the rest of gpool is: no flags, no config file, no
// logging, no process-wide state. A program constructs a Config, calls New,
// Listen and Serve, and reads Stat, Clients and Waiting for its own
// monitoring. examples/gpoolproxy is the smallest such program.
//
// It speaks the protocol itself, from the standard library, and depends on
// nothing outside this module.
package pgproxy
