// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"context"
	"errors"
	"time"
)

// recoveryQuery asks a server older than PostgreSQL 14, which does not report
// in_hot_standby, whether it is a standby.
const recoveryQuery = "SELECT pg_catalog.pg_is_in_recovery()"

// roleTimeout bounds the recovery query when the route sets no
// connect_timeout: a server that logs a client in and then stalls must not
// hold a dial for ever.
const roleTimeout = 5 * time.Second

var errRoleAnswer = errors.New("pgproxy: the server did not say whether it is a standby")

// role says whether the server just logged in to is a primary or a standby.
//
// PostgreSQL 14 and later report it unasked, as in_hot_standby, among the
// settings sent at login, which costs nothing. Older servers are asked, once
// per connection, before the connection is pooled.
func (l *login) role(ctx context.Context, timeout time.Duration) (int32, error) {
	if value, ok := l.statuses["in_hot_standby"]; ok {
		if value == "on" {
			return roleStandby, nil
		}
		return rolePrimary, nil
	}
	if timeout <= 0 {
		timeout = roleTimeout
	}
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = l.conn.SetDeadline(deadline)
	defer l.conn.SetDeadline(time.Time{})

	if _, err := l.conn.Write(simpleQuery(recoveryQuery)); err != nil {
		return roleUnknown, err
	}
	role, failed := roleUnknown, error(nil)
	for range maxLoginMessages {
		kind, body, err := l.receive()
		if err != nil {
			return roleUnknown, err
		}
		switch kind {
		case msgDataRow:
			if value, ok := lastColumn(body); ok {
				role = rolePrimary
				if value == "t" {
					role = roleStandby
				}
			}
		case msgErrorResponse:
			failed = parseServerError(body)
		case msgReadyForQuery:
			if failed != nil {
				return roleUnknown, failed
			}
			if role == roleUnknown {
				return roleUnknown, errRoleAnswer
			}
			// Nothing may be left buffered: the connection becomes a bare
			// descriptor next.
			if l.reader.Buffered() != 0 {
				return roleUnknown, errLoginProtocol
			}
			return role, nil
		}
	}
	return roleUnknown, errLoginProtocol
}

// close ends a login that is not going to be pooled, asking politely first.
func (l *login) close() {
	_ = l.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, _ = l.conn.Write(terminate)
	_ = l.conn.Close()
}
