// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/nextar/pkg/pooling"
)

// encryptedUpstream is the test server's connection string with TLS required,
// skipping the test when the server does not offer it.
func encryptedUpstream(t *testing.T) string {
	t.Helper()

	url := upstreamURL(t, appName)
	for _, mode := range []string{"disable", "prefer", "allow", "verify-ca", "verify-full"} {
		url = strings.Replace(url, "sslmode="+mode, "sslmode=require", 1)
	}
	if !strings.Contains(url, "sslmode=require") {
		url += "&sslmode=require"
	}

	probe, err := dialClient(t.Context(), url)
	if err != nil {
		t.Skipf("the server does not take TLS: %v", err)
	}
	probe.close()
	return url
}

// startEncryptedProxy runs a proxy that speaks TLS on both sides, and returns
// a connection string that requires it.
func startEncryptedProxy(t *testing.T, pool pooling.Config) string {
	t.Helper()

	upstream := encryptedUpstream(t)
	certificate, key := selfSigned(t)
	url := startProxyWith(t, func(config *Config) {
		config.Upstream = upstream
		config.Pool = pool
		config.TLSCert, config.TLSKey = certificate, key
	})
	return strings.Replace(url, "sslmode=disable", "sslmode=require", 1)
}

// TLS used to be bridged: every encrypted connection, client or server, got a
// socket pair and two goroutines copying across it, because crypto/tls wants
// a net.Conn and the event loop has only descriptors. Each message then
// crossed four more system calls and two goroutine wake-ups, which was 161 µs
// of CPU a query against 46 in the clear, and each connection held two stacks
// and two 32 KiB copy buffers.
//
// Now the loop drives the *tls.Conn itself, so a connected TLS client costs
// what a plaintext one does: no goroutine. Counted here with every client
// connected and every backend open, and both legs checked to be encrypted.
func TestTLSConnectionsCostNoGoroutine(t *testing.T) {
	const clients, backends = 24, 4
	url := startEncryptedProxy(t, pooling.Config{MaxConns: backends, MinConns: backends})

	first := connect(t, url)
	if !first.login.encrypted {
		t.Fatal("the client connection is not TLS")
	}
	if encrypted, err := first.value("SELECT ssl::text FROM pg_stat_ssl WHERE pid = pg_backend_pid()"); err != nil || encrypted != "true" {
		t.Fatalf("the server connection is not TLS: ssl = %q, %v", encrypted, err)
	}

	settle := func() int {
		runtime.GC()
		time.Sleep(50 * time.Millisecond)
		return runtime.NumGoroutine()
	}
	before := settle()

	conns := make([]*wireClient, clients)
	for i := range conns {
		conns[i] = connect(t, url)
		if _, err := conns[i].value("SELECT $1::int", i); err != nil {
			t.Fatalf("query on client %d = %v", i, err)
		}
	}

	// The handshake goroutines have exited by now; what is left is what the
	// connections themselves cost. A bridge would be two per client.
	if grown := settle() - before; grown >= clients {
		t.Fatalf("goroutines grew by %d for %d TLS clients, so connections are still bridged", grown, clients)
	}
}

// What the kernel refuses of an encrypted record cannot be half-sent and
// dropped: a record goes whole or the stream is corrupt. A client that is slow
// to read a large result makes the proxy hold ciphertext, and the backend
// must not be read while it does. Before the loop drove TLS itself nothing
// could exercise this, because the bridge's goroutines simply blocked.
func TestTLSCarriesLargeMessagesThroughBackpressure(t *testing.T) {
	url := startEncryptedProxy(t, pooling.Config{MaxConns: 1})
	conn := connect(t, url)
	conn.timeout = 30 * time.Second

	const resultSize = 8 << 20
	if err := conn.send(append(frontendBatch("", "SELECT repeat('r', $1::int)", resultSize), frontendSync())...); err != nil {
		t.Fatalf("send = %v", err)
	}
	// Long enough for every socket buffer on the way to fill.
	time.Sleep(300 * time.Millisecond)
	rows, err := conn.untilReady()
	if err != nil {
		t.Fatalf("large result = %v", err)
	}
	if len(rows) != 1 || len(rows[0][0]) != resultSize || strings.Trim(rows[0][0], "r") != "" {
		t.Fatalf("large result arrived as %d rows, not one of %d bytes of 'r'", len(rows), resultSize)
	}

	// And the other way, a parameter larger than any one record or read.
	const paramSize = 3 << 20
	length, err := conn.number("SELECT length($1::text)", strings.Repeat("p", paramSize))
	if err != nil || length != paramSize {
		t.Fatalf("large parameter came through as %d bytes, %v; want %d", length, err, paramSize)
	}

	// The connection is still in step afterwards.
	if answer, err := conn.number("SELECT $1::int * 2", 21); err != nil || answer != 42 {
		t.Fatalf("query after the large messages = %d, %v", answer, err)
	}
}

// Rolling back what a vanished client left open is a round trip the proxy
// makes on the backend itself, off the event loop. Over a TLS server
// connection that round trip has to go through the same *tls.Conn the loop
// uses: writing ROLLBACK to the descriptor in the clear would be a protocol
// error to the server's TLS layer. MaxConns 1 makes the next client depend on
// the rolled-back connection, so a failure here is a hang or a dropped backend.
func TestTLSRollsBackAnAbandonedTransaction(t *testing.T) {
	url := startEncryptedProxy(t, pooling.Config{MaxConns: 1})

	table := fmt.Sprintf("gpoolproxy_tls_abandoned_%d", time.Now().UnixNano()%1_000_000_000)
	setup := connect(t, url)
	if _, err := setup.query(fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY)", table)); err != nil {
		t.Fatalf("CREATE TABLE = %v", err)
	}
	t.Cleanup(func() {
		_, _ = setup.query(fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
	})
	before, err := setup.number("SELECT pg_backend_pid()")
	if err != nil {
		t.Fatalf("pg_backend_pid() = %v", err)
	}

	abandoner, err := dialClient(t.Context(), url)
	if err != nil {
		t.Fatalf("dialClient() = %v", err)
	}
	if _, err := abandoner.query("BEGIN"); err != nil {
		t.Fatalf("BEGIN = %v", err)
	}
	if _, err := abandoner.query(fmt.Sprintf("INSERT INTO %s VALUES (1)", table)); err != nil {
		t.Fatalf("INSERT = %v", err)
	}
	if err := abandoner.conn.Close(); err != nil {
		t.Fatalf("closing the socket = %v", err)
	}

	setup.timeout = 20 * time.Second
	if _, err := setup.query(fmt.Sprintf("INSERT INTO %s VALUES (1)", table)); err != nil {
		t.Fatalf("the abandoned transaction was not rolled back: %v", err)
	}
	// The same backend, so it was rolled back rather than thrown away.
	if after, err := setup.number("SELECT pg_backend_pid()"); err != nil || after != before {
		t.Fatalf("backend pid went from %d to %d (%v): the connection was replaced, not rolled back", before, after, err)
	}
}
