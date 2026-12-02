// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"time"
)

// DefaultAuthQuery is what AuthLookup runs when AuthQuery is not given. It
// reads the catalog directly, which needs a superuser. A lookup role that is
// not one is given a SECURITY DEFINER function instead; see AuthQuery.
const DefaultAuthQuery = "SELECT rolpassword FROM pg_catalog.pg_authid" +
	" WHERE rolname = $1 AND rolcanlogin AND (rolvaliduntil IS NULL OR rolvaliduntil > now())"

// lookupTimeout bounds one lookup, dial included. It runs while a client waits
// in its handshake, and a server that does not answer must not hold the client
// there for longer than a login would take.
const lookupTimeout = 5 * time.Second

// Message types a lookup reads or writes, beyond those of the startup phase.
const (
	msgDataRow = 'D'
)

var errLookup = errors.New("pgproxy: AuthQuery did not complete")

// lookup asks PostgreSQL for a role's SCRAM verifier, so the proxy checks a
// client against the password the server has now rather than a copy of it.
//
// It keeps one connection, signed in as the lookup role, and runs one query at
// a time on it: a lookup is a single round trip, and logins are rare next to
// queries. The user name is a bound parameter, never part of the SQL.
type lookup struct {
	target *upstream
	query  string

	mu   sync.Mutex
	conn *login
}

func newLookup(connection, query string) (*lookup, error) {
	target, err := parseUpstream(connection)
	if err != nil {
		return nil, err
	}
	if query == "" {
		query = DefaultAuthQuery
	}
	return &lookup{target: target, query: query}, nil
}

// verifier reports the role's verifier, and false for a role the query does not
// return, whose secret is not SCRAM (md5, or none), or when the lookup failed.
// The caller cannot tell these apart, and must not: each is a refusal, and the
// handshake makes all of them cost the same.
func (l *lookup) verifier(ctx context.Context, user string) (verifier, bool) {
	ctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()

	l.mu.Lock()
	defer l.mu.Unlock()

	secret, err := l.ask(ctx, user)
	if err != nil {
		return verifier{}, false
	}
	v, err := parseVerifier(secret)
	return v, err == nil
}

// ask runs the query once, on a fresh connection if the one kept has gone.
func (l *lookup) ask(ctx context.Context, user string) (string, error) {
	reused := l.conn != nil
	secret, err := l.run(ctx, user)
	var server *serverError
	if err != nil && reused && !errors.As(err, &server) && ctx.Err() == nil {
		// The kept connection may have been closed by the server while idle.
		// One more try on a new one tells that apart from a server that is down.
		secret, err = l.run(ctx, user)
	}
	return secret, err
}

// run sends the query and reads its answer. A failure that leaves the
// connection in an unknown state closes it.
func (l *lookup) run(ctx context.Context, user string) (string, error) {
	if l.conn == nil {
		conn, err := l.target.connect(ctx)
		if err != nil {
			return "", err
		}
		l.conn = conn
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = l.conn.conn.SetDeadline(deadline)
	}

	secret, err := l.exchange(user)
	var server *serverError
	if err != nil && !errors.As(err, &server) {
		_ = l.conn.conn.Close()
		l.conn = nil
	}
	return secret, err
}

// exchange is one extended-protocol query with the user as its parameter.
func (l *lookup) exchange(user string) (string, error) {
	if _, err := l.conn.conn.Write(lookupMessages(l.query, user)); err != nil {
		return "", err
	}

	var (
		secret string
		found  bool
		failed error
	)
	for range maxLoginMessages {
		kind, body, err := l.conn.receive()
		if err != nil {
			return "", err
		}
		switch kind {
		case msgDataRow:
			if !found {
				secret, found = lastColumn(body)
			}
		case msgErrorResponse:
			failed = parseServerError(body)
		case msgReadyForQuery:
			if failed != nil {
				return "", failed
			}
			if !found {
				return "", errLookup
			}
			return secret, nil
		}
	}
	return "", errLoginProtocol
}

// lookupMessages is Parse, Bind, Execute and Sync for one text parameter.
func lookupMessages(query, user string) []byte {
	out := appendMessage(nil, msgParse, terminated(""), terminated(query), []byte{0, 0})

	bind := append(terminated(""), terminated("")...)
	bind = binary.BigEndian.AppendUint16(bind, 0) // parameters in text
	bind = binary.BigEndian.AppendUint16(bind, 1)
	bind = binary.BigEndian.AppendUint32(bind, uint32(len(user)))
	bind = append(bind, user...)
	bind = binary.BigEndian.AppendUint16(bind, 0) // results in text
	out = appendMessage(out, msgBind, bind)

	out = appendMessage(out, msgExecute, terminated(""), []byte{0, 0, 0, 1})
	return appendMessage(out, msgSync)
}

// lastColumn reads the last column of a DataRow as text. The last, so that
// PgBouncer's own form of auth_query, which returns the name and then the
// secret, works unchanged. A NULL is no secret.
func lastColumn(body []byte) (string, bool) {
	if len(body) < 2 {
		return "", false
	}
	columns := int(binary.BigEndian.Uint16(body))
	body = body[2:]
	var value []byte
	for range columns {
		if len(body) < 4 {
			return "", false
		}
		size := int32(binary.BigEndian.Uint32(body))
		body = body[4:]
		if size < 0 {
			value = nil
			continue
		}
		if int(size) > len(body) {
			return "", false
		}
		value, body = body[:size], body[size:]
	}
	if value == nil {
		return "", false
	}
	return string(value), true
}

// close ends the kept connection.
func (l *lookup) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn != nil {
		_, _ = l.conn.conn.Write(terminate)
		_ = l.conn.conn.Close()
		l.conn = nil
	}
}
