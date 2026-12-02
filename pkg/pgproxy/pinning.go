// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Pinning keeps a client on one server connection while it holds session
// state, so that a pool in transaction mode serves clients that need a session
// without a second pool in session mode beside it.
//
// The proxy reads each statement before it forwards it. One that leaves state
// on the session pins its client to the connection it is on: a session-level
// advisory lock (pg_advisory_lock, not pg_advisory_xact_lock), LISTEN, a SET
// that is not SET LOCAL, set_config, a temporary table, a cursor WITH HOLD or
// an SQL-level PREPARE. Migration tools such as Flyway and Liquibase take an
// advisory lock for the whole run, which is the case this exists for.
//
// A pinned client is unpinned when a statement that may clear its state —
// an unlock, UNLISTEN, RESET, DISCARD, CLOSE, DEALLOCATE or DROP — is followed
// by a transaction boundary at which the server reports none left; the proxy
// asks with one query, then and only then. A client that leaves still pinned
// has its connection reset with DISCARD ALL before anyone else gets it, so a
// migration that crashed holding its lock does not pass the lock on.
//
// What the reading cannot see, it cannot pin: a SET or a lock taken inside a
// function or a DO block. Always pins such clients from their first statement.
type Pinning struct {
	// Off turns pinning off: every client is in transaction mode, and session
	// state left on a connection is the next client's.
	Off bool

	// MaxPinned bounds the server connections pinned clients may hold. Zero
	// is a quarter of the pool's MaxConns, at least one; it is never more than
	// MaxConns less one, so a pool of more than one connection always has one
	// to share. A statement that would pin a client past it is refused before
	// it runs, with SQLSTATE 53300; the client's connection stays usable.
	MaxPinned int

	// Always pins the clients a rule matches from their first statement.
	Always []SessionRule
}

// SessionRule matches clients by the user they sign in as and the
// application_name they give at startup. An empty field matches anything; an
// ApplicationName ending in '*' matches by prefix.
type SessionRule struct {
	User            string
	ApplicationName string
}

// matches reports whether a client signing in as user with application is
// one the rule names.
func (r SessionRule) matches(user, application string) bool {
	if r.User != "" && r.User != user {
		return false
	}
	switch name := r.ApplicationName; {
	case name == "":
		return true
	case strings.HasSuffix(name, "*"):
		return strings.HasPrefix(application, name[:len(name)-1])
	default:
		return name == application
	}
}

// String is how the rule is reported as a reason for a pin.
func (r SessionRule) String() string {
	switch {
	case r.User == "":
		return "always: " + r.ApplicationName
	case r.ApplicationName == "":
		return "always: " + r.User
	default:
		return "always: " + r.User + " " + r.ApplicationName
	}
}

func (p Pinning) validate() error {
	if p.MaxPinned < 0 {
		return fmt.Errorf("pgproxy: Pinning.MaxPinned must not be negative, got %d", p.MaxPinned)
	}
	for _, r := range p.Always {
		if r.User == "" && r.ApplicationName == "" {
			return errors.New("pgproxy: a Pinning.Always rule needs a User, an ApplicationName or both; one with neither would pin every client")
		}
		if strings.Contains(strings.TrimSuffix(r.ApplicationName, "*"), "*") {
			return fmt.Errorf("pgproxy: Pinning.Always ApplicationName %q: '*' is allowed only at the end", r.ApplicationName)
		}
	}
	return nil
}

// limit is how many connections pinned clients may hold in a pool of
// maxConns.
func (p Pinning) limit(maxConns int32) int32 {
	n := int32(p.MaxPinned)
	if n == 0 {
		n = max(1, maxConns/4)
	}
	if maxConns > 1 {
		n = min(n, maxConns-1)
	}
	return max(1, n)
}

// always reports the rule that pins a client from the start, if one does.
func (p Pinning) always(user, application string) (SessionRule, bool) {
	for _, r := range p.Always {
		if r.matches(user, application) {
			return r, true
		}
	}
	return SessionRule{}, false
}

// equal reports whether two settings are the same.
func (p Pinning) equal(o Pinning) bool {
	return p.Off == o.Off && p.MaxPinned == o.MaxPinned && slices.Equal(p.Always, o.Always)
}
