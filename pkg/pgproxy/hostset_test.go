// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// roleServer is a stand-in PostgreSQL that logs anyone in and says whether it
// is a standby: in the in_hot_standby setting, as PostgreSQL 14 and later do,
// or, when old is set, only when asked with the recovery query.
type roleServer struct {
	listener net.Listener
	standby  atomic.Bool
	old      bool
	logins   atomic.Int32
	cancels  atomic.Int32
	wg       sync.WaitGroup

	mu    sync.Mutex
	conns map[net.Conn]bool
}

func startRoleServer(t *testing.T, standby, old bool) *roleServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() = %v", err)
	}
	s := &roleServer{listener: listener, old: old, conns: map[net.Conn]bool{}}
	s.standby.Store(standby)
	s.wg.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[conn] = true
			s.mu.Unlock()
			s.wg.Go(func() { s.serve(conn) })
		}
	})
	t.Cleanup(s.stop)
	return s
}

// stop takes the server down: new dials are refused from here on.
func (s *roleServer) stop() {
	_ = s.listener.Close()
	s.mu.Lock()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *roleServer) address() string { return s.listener.Addr().String() }

func (s *roleServer) serve(conn net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		conn.Close()
	}()
	reader := bufio.NewReader(conn)
	var length [4]byte
	if _, err := io.ReadFull(reader, length[:]); err != nil {
		return
	}
	startup := make([]byte, binary.BigEndian.Uint32(length[:])-4)
	if _, err := io.ReadFull(reader, startup); err != nil {
		return
	}
	if binary.BigEndian.Uint32(startup) == cancelRequestCode {
		s.cancels.Add(1)
		return
	}
	s.logins.Add(1)
	buf := appendAuthentication(nil, authOK, nil)
	buf = appendParameterStatus(buf, "server_version", "16.0")
	if !s.old {
		buf = appendParameterStatus(buf, "in_hot_standby", onOff(s.standby.Load()))
	}
	buf = appendBackendKeyData(buf, 7, []byte{1, 2, 3, 4})
	buf = appendReadyForQuery(buf, txIdle)
	if _, err := conn.Write(buf); err != nil {
		return
	}
	for {
		var header [headerSize]byte
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(header[1:])-4)
		if _, err := io.ReadFull(reader, body); err != nil {
			return
		}
		switch header[0] {
		case msgTerminate:
			return
		case msgQuery:
			answer := "f"
			if s.standby.Load() {
				answer = "t"
			}
			row := binary.BigEndian.AppendUint16(nil, 1)
			row = binary.BigEndian.AppendUint32(row, 1)
			row = append(row, answer...)
			out := appendMessage(nil, msgDataRow, row)
			out = appendMessage(out, 'C', []byte("SELECT 1\x00"))
			if _, err := conn.Write(appendReadyForQuery(out, txIdle)); err != nil {
				return
			}
		}
	}
}

func onOff(on bool) string {
	if on {
		return "on"
	}
	return "off"
}

// hostsFor is the host set of a route over servers, the first as Upstream.
func hostsFor(t *testing.T, target string, servers ...*roleServer) *hostSet {
	t.Helper()
	base, err := parseUpstream("postgres://app:pw@" + servers[0].address() + "/db?sslmode=disable&connect_timeout=2")
	if err != nil {
		t.Fatalf("parseUpstream() = %v", err)
	}
	route := Route{Database: "db", Upstream: "x", Target: target}
	for _, s := range servers[1:] {
		route.Hosts = append(route.Hosts, s.address())
	}
	set, err := newHostSet(route, base)
	if err != nil {
		t.Fatalf("newHostSet() = %v", err)
	}
	return set
}

func same(u *upstream) *upstream { return u }

// dialOnce connects through set and reports which server it reached.
func dialOnce(t *testing.T, set *hostSet) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	established, server, err := set.connect(ctx, same, nil)
	if err != nil {
		return "", err
	}
	established.close()
	return server.address, nil
}

// TestPrimaryTargetFindsThePrimary: a route listing a replica first must still
// send writes to the primary, wherever it is in the list.
func TestPrimaryTargetFindsThePrimary(t *testing.T) {
	for _, old := range []bool{false, true} {
		name := "in_hot_standby"
		if old {
			name = "recovery query"
		}
		t.Run(name, func(t *testing.T) {
			replica := startRoleServer(t, true, old)
			primary := startRoleServer(t, false, old)
			set := hostsFor(t, TargetPrimary, replica, primary)

			for range 3 {
				got, err := dialOnce(t, set)
				if err != nil {
					t.Fatalf("connect() = %v", err)
				}
				if got != primary.address() {
					t.Fatalf("connected to %s, want the primary %s", got, primary.address())
				}
			}
			// Once roles are known, the primary is dialled first: the replica
			// is not logged in to again for every connection.
			if n := replica.logins.Load(); n != 1 {
				t.Errorf("the replica was logged in to %d times, want 1 (only to learn its role)", n)
			}
		})
	}
}

// TestPrimaryTargetFollowsAFailover is the failover itself: the primary goes
// away, the replica is promoted, and the next connection goes to it with no
// change to the route.
func TestPrimaryTargetFollowsAFailover(t *testing.T) {
	primary := startRoleServer(t, false, false)
	replica := startRoleServer(t, true, false)
	set := hostsFor(t, TargetPrimary, primary, replica)

	if got, err := dialOnce(t, set); err != nil || got != primary.address() {
		t.Fatalf("before the failover: %s, %v; want %s", got, err, primary.address())
	}
	primary.stop()
	replica.standby.Store(false)

	got, err := dialOnce(t, set)
	if err != nil {
		t.Fatalf("after the failover: connect() = %v", err)
	}
	if got != replica.address() {
		t.Fatalf("after the failover: connected to %s, want the promoted %s", got, replica.address())
	}
	stats := set.stats()
	if !stats[0].Down || stats[1].Role != "primary" {
		t.Errorf("stats = %+v, want the old primary down and the promoted one primary", stats)
	}
}

// TestPrimaryTargetRefusesOnlyStandbys: with no primary there is nothing to
// write to, and pooling a standby would turn every write into an error later.
func TestPrimaryTargetRefusesOnlyStandbys(t *testing.T) {
	a := startRoleServer(t, true, false)
	b := startRoleServer(t, true, false)
	_, err := dialOnce(t, hostsFor(t, TargetPrimary, a, b))
	if err == nil || !strings.Contains(err.Error(), "no server of the route is a primary") {
		t.Fatalf("connect() = %v, want no primary", err)
	}
}

// TestStandbyTargetSpreadsOverReplicas: reads go to the replicas in turn, and
// never to the primary while a replica answers.
func TestStandbyTargetSpreadsOverReplicas(t *testing.T) {
	primary := startRoleServer(t, false, false)
	r1 := startRoleServer(t, true, false)
	r2 := startRoleServer(t, true, false)
	set := hostsFor(t, TargetStandby, primary, r1, r2)

	seen := map[string]int{}
	for range 20 {
		got, err := dialOnce(t, set)
		if err != nil {
			t.Fatalf("connect() = %v", err)
		}
		seen[got]++
	}
	if seen[primary.address()] != 0 {
		t.Errorf("%d reads went to the primary while replicas answered", seen[primary.address()])
	}
	if seen[r1.address()] < 5 || seen[r2.address()] < 5 {
		t.Errorf("reads were not spread over the replicas: %v (primary %s, replicas %s %s) %+v", seen, primary.address(), r1.address(), r2.address(), set.stats())
	}
}

// TestStandbyTargetFallsBackToThePrimary: with every replica down, reads still
// work, on the primary; and come back to a replica when one returns.
func TestStandbyTargetFallsBackToThePrimary(t *testing.T) {
	primary := startRoleServer(t, false, false)
	replica := startRoleServer(t, true, false)
	set := hostsFor(t, TargetStandby, primary, replica)
	replica.stop()

	got, err := dialOnce(t, set)
	if err != nil {
		t.Fatalf("connect() = %v", err)
	}
	if got != primary.address() {
		t.Fatalf("connected to %s, want the primary %s as the fallback", got, primary.address())
	}
}

// TestDownHostIsTriedLast: a server that just failed must not cost the next
// dial a connect timeout while another one answers.
func TestDownHostIsTriedLast(t *testing.T) {
	a := startRoleServer(t, false, false)
	b := startRoleServer(t, false, false)
	set := hostsFor(t, TargetAny, a, b)
	set.hosts[0].failed(time.Now().UnixNano())

	got, err := dialOnce(t, set)
	if err != nil || got != b.address() {
		t.Fatalf("connected to %s, %v; want %s while %s is down", got, err, b.address(), a.address())
	}
	if n := a.logins.Load(); n != 0 {
		t.Errorf("the down server was dialled %d times", n)
	}
}

// TestCancelGoesToTheBackendsServer: with several servers, a cancellation sent
// to any other than the one running the query is ignored by PostgreSQL.
func TestCancelGoesToTheBackendsServer(t *testing.T) {
	a := startRoleServer(t, false, false)
	b := startRoleServer(t, true, false)
	set := hostsFor(t, TargetStandby, a, b)
	base := set.hosts[0].server
	driver := &backendDriver{upstream: base, hosts: set}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	established, server, err := driver.connect(ctx, nil)
	if err != nil {
		t.Fatalf("connect() = %v", err)
	}
	defer established.close()
	if err := driver.cancel(ctx, server, 7, []byte{1, 2, 3, 4}); err != nil {
		t.Fatalf("cancel() = %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for b.cancels.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if b.cancels.Load() != 1 || a.cancels.Load() != 0 {
		t.Errorf("cancels: replica %d, primary %d; want the replica, which ran it", b.cancels.Load(), a.cancels.Load())
	}
}

func TestValidateHosts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		route Route
		ok    bool
	}{
		{"none", Route{}, true},
		{"primary", Route{Target: TargetPrimary, Hosts: []string{"db2:5432", "[::1]:5433"}}, true},
		{"unknown target", Route{Target: "read-write"}, false},
		{"no port", Route{Hosts: []string{"db2"}}, false},
		{"bad port", Route{Hosts: []string{"db2:99999"}}, false},
		{"socket", Route{Hosts: []string{"/run/postgresql:5432"}}, false},
		{"list smuggled", Route{Hosts: []string{"a,b:5432"}}, false},
		{"twice", Route{Hosts: []string{"db2:5432", "db2:5432"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateHosts(tc.route); (err == nil) != tc.ok {
				t.Errorf("validateHosts() = %v, want ok %v", err, tc.ok)
			}
		})
	}
}

// TestHostsKeepTheirOwnTLSName: verify-full checks each server's certificate
// against that server's name, not the first one's.
func TestHostsKeepTheirOwnTLSName(t *testing.T) {
	base, err := parseUpstream("postgres://app:pw@db1.example:5432/db?sslmode=verify-full")
	if err != nil {
		t.Fatalf("parseUpstream() = %v", err)
	}
	set, err := newHostSet(Route{Database: "db", Hosts: []string{"db2.example:5433"}, Target: TargetPrimary}, base)
	if err != nil {
		t.Fatalf("newHostSet() = %v", err)
	}
	if got := set.hosts[1].server.tls.ServerName; got != "db2.example" {
		t.Errorf("ServerName = %q, want db2.example", got)
	}
	if got := base.tls.ServerName; got != "db1.example" {
		t.Errorf("the first server's ServerName changed to %q", got)
	}
}
