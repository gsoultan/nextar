// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"bytes"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PinnedClient is a client holding a server connection between transactions
// because it holds session state there, as Proxy.Pinned reports it.
type PinnedClient struct {
	Database        string
	User            string
	ApplicationName string
	// Address is the client's own, as the proxy's listener saw it.
	Address string
	Since   time.Time
	// Reasons is why, one per kind of state: "advisory lock", "LISTEN
	// orders", "SET search_path", or the Pinning.Always rule that matched.
	Reasons []string
	// BackendPID is the server process the client holds, for
	// pg_stat_activity, pg_cancel_backend and pg_terminate_backend.
	BackendPID uint32
	// OverCap says the pin was taken past MaxPinned: by a query too large to
	// be read before it was sent, or a Parse that followed others in its batch.
	OverCap bool
}

// clientIdentity is a client as it named itself at startup.
type clientIdentity struct {
	user, application, address string
}

// pin is a session's hold on its backend between transactions.
type pin struct {
	reasons []string
	// always is set for a pin a Pinning.Always rule took, which nothing
	// clears.
	always bool
	// check says a statement since the last look may have cleared the state,
	// so the next transaction boundary asks the server whether any is left.
	check bool
}

// pins is a pool's pinned sessions.
type pins struct {
	// policy is the pool's Pinning; a Reload replaces it.
	policy atomic.Pointer[Pinning]

	// count is how many sessions are pinned, taken and given back without
	// the lock so that the common path, a client that never pins, costs a
	// load.
	count atomic.Int32

	// refused counts statements refused at the cap.
	refused atomic.Int64

	mu      sync.Mutex
	clients map[*session]*PinnedClient
}

func (ps *pins) setPolicy(p Pinning) {
	p.Always = slices.Clone(p.Always)
	ps.policy.Store(&p)
}

func (ps *pins) current() Pinning {
	if p := ps.policy.Load(); p != nil {
		return *p
	}
	return Pinning{}
}

// take counts a session in, unless the pool is at its cap, or past it when
// force says the statement has already gone and cannot be refused.
func (ps *pins) take(limit int32, force bool) bool {
	for {
		n := ps.count.Load()
		if n >= limit && !force {
			return false
		}
		if ps.count.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (ps *pins) record(s *session, info *PinnedClient) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.clients == nil {
		ps.clients = make(map[*session]*PinnedClient)
	}
	ps.clients[s] = info
}

func (ps *pins) give(s *session) {
	ps.mu.Lock()
	delete(ps.clients, s)
	ps.mu.Unlock()
	ps.count.Add(-1)
}

func (ps *pins) list() []PinnedClient {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	out := make([]PinnedClient, 0, len(ps.clients))
	for _, c := range ps.clients {
		cp := *c
		cp.Reasons = slices.Clone(c.Reasons)
		out = append(out, cp)
	}
	return out
}

// pinLimit is how many sessions of pl may be pinned now.
func (pl *pool) pinLimit() int32 {
	return pl.pins.current().limit(pl.core.MaxConns())
}

// probeSQL asks a pinned connection whether any session state is left on it.
// Each term is state that would follow the connection to its next client; the
// last two are a SET, or set_config, in force, and a SET ROLE or SET SESSION
// AUTHORIZATION. Settings a client gave at startup are not "session" sourced.
const probeSQL = "SELECT (SELECT count(*) FROM pg_catalog.pg_locks WHERE locktype = 'advisory' AND pid = pg_catalog.pg_backend_pid())" +
	" + (SELECT count(*) FROM pg_catalog.pg_listening_channels())" +
	" + (SELECT count(*) FROM pg_catalog.pg_cursors WHERE is_holdable)" +
	" + (SELECT count(*) FROM pg_catalog.pg_prepared_statements WHERE from_sql)" +
	" + (SELECT count(*) FROM pg_catalog.pg_class WHERE relnamespace = pg_catalog.pg_my_temp_schema())" +
	" + (SELECT count(*) FROM pg_catalog.pg_settings WHERE source = 'session')" +
	" + (current_user <> session_user)::int"

// msgNotificationResponse is a NOTIFY delivered to a listening session. It
// may arrive at any time, between transactions too.
const msgNotificationResponse = 'A'

// probe is the message that asks.
var probe = simpleQuery(probeSQL)

// refusal is what runs in place of a statement refused at the cap: the server
// raises the error itself, so the client sees what any failed statement shows
// it, and a transaction it was in is failed as it would have been.
func refusal(limit int32) []byte {
	return simpleQuery("DO $pgproxy$BEGIN RAISE EXCEPTION USING ERRCODE = '53300', MESSAGE = " +
		"'pgproxy: this statement keeps session state, which pins the client to one server connection, and the " +
		strconv.Itoa(int(limit)) + " this pool allows for that are in use', HINT = 'Raise Pinning.MaxPinned, " +
		"or end a session that holds its connection.'; END$pgproxy$")
}

// statementText is the SQL a Query or a Parse carries.
func statementText(kind byte, message []byte) []byte {
	body := message[headerSize:]
	if kind == msgParse {
		i := bytes.IndexByte(body, 0)
		if i < 0 {
			return nil
		}
		body = body[i+1:]
	}
	if i := bytes.IndexByte(body, 0); i >= 0 {
		body = body[:i]
	}
	return body
}

// watches reports whether a client message carries SQL the session reads.
func watches(kind byte) bool {
	return kind == msgQuery || kind == msgParse
}

// inspect reads a whole Query or Parse before it is sent, and pins the
// session if it must. It reports whether the statement is to be refused
// instead: a pin is needed, the pool is at its cap, and refusing is clean,
// which refusable says. The session holds a backend.
func (s *session) inspect(kind byte, message []byte, refusable bool) (refuse bool) {
	policy := s.pool.pins.current()
	if policy.Off {
		return false
	}
	found := scanSQL(statementText(kind, message))
	return s.apply(found, refusable)
}

// apply acts on what a statement was found to do. It reports whether the
// statement is to be refused, which only a refusable one can be.
func (s *session) apply(found scanFindings, refusable bool) (refuse bool) {
	reasons := found.pins
	if s.pin == nil && s.always != "" {
		reasons = append([]string{s.always}, reasons...)
	}
	if len(reasons) == 0 {
		s.cleared(found.clears)
		return false
	}
	if s.pin == nil {
		limit := s.pool.pinLimit()
		if !s.pool.pins.take(limit, !refusable) {
			s.pool.pins.refused.Add(1)
			return true
		}
		s.pin = &pin{always: s.always != ""}
		s.notePin(time.Now(), s.pool.pins.count.Load() > limit)
	}
	s.addReasons(reasons)
	s.cleared(found.clears)
	return false
}

// cleared notes a statement that may have removed session state.
func (s *session) cleared(clears bool) {
	if clears && s.pin != nil && !s.pin.always {
		s.pin.check = true
	}
}

// notePin records a new pin where Proxy.Pinned can see it.
func (s *session) notePin(since time.Time, over bool) {
	info := &PinnedClient{Database: s.pool.database, User: s.user, ApplicationName: s.application,
		Address: s.address, Since: since, OverCap: over}
	if s.backend != nil {
		info.BackendPID = s.backend.pid
	}
	s.pinInfo = info
	s.pool.pins.record(s, info)
}

func (s *session) addReasons(reasons []string) {
	added := false
	for _, r := range reasons {
		if !slices.Contains(s.pin.reasons, r) && len(s.pin.reasons) < maxPinReason {
			s.pin.reasons = append(s.pin.reasons, r)
			added = true
		}
	}
	if !added {
		return
	}
	// The record others read is replaced, never changed in place.
	info := *s.pinInfo
	info.Reasons = slices.Clone(s.pin.reasons)
	s.pinInfo = &info
	s.pool.pins.record(s, &info)
}

// unpin gives the session's pin back. Its backend is free to go at the next
// boundary.
func (s *session) unpin() {
	if s.pin == nil {
		return
	}
	s.pin, s.pinInfo = nil, nil
	s.pool.pins.give(s)
}

// startProbe asks the held backend whether any session state is left on it.
// The answer is the proxy's: feedBackend reads it instead of relaying it.
func (s *session) startProbe() {
	s.pin.check = false
	if err := s.backend.sock.send(s.worker, probe); err != nil {
		s.fault(&s.backend.sock)
		return
	}
	s.probing, s.probeState, s.probeFailed = true, -1, false
	s.pending++
}

// probeReply reads one message of the probe's answer, and reports whether it
// was the last.
func (s *session) probeReply(kind byte, message []byte) (done bool) {
	switch kind {
	case msgDataRow:
		if v, ok := lastColumn(message[headerSize:]); ok {
			if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				s.probeState = n
			}
		}
	case msgErrorResponse:
		s.probeFailed = true
	case msgReadyForQuery:
		return true
	}
	return false
}

// probed acts on the probe's answer, at its ReadyForQuery.
func (s *session) probed(status byte) {
	s.probing = false
	if s.pending > 0 {
		s.pending--
	}
	s.backend.txStatus = status
	if !s.probeFailed && s.probeState == 0 && s.pin != nil && !s.pin.always {
		s.unpin()
	}
}

// taint marks a backend that leaves with a pinned session's state on it, so
// the pool resets it before anyone else has it.
func (b *backend) taint() {
	b.tainted.Store(true)
}
