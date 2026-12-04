// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"crypto/tls"
	"io"
	"net"
	"syscall"
	"time"
)

// handoff is the transport under a TLS connection that the event loop will
// serve once its login is over.
//
// crypto/tls wants a net.Conn, and a net.Conn blocks. The handshake and the
// login are a conversation with a deadline, so they run on a goroutine over
// the real connection, as before. Then the socket is taken over: handoff stops
// passing calls to that connection and starts making non-blocking system calls
// on the descriptor, and a worker drives the same *tls.Conn directly — reading
// a record when the socket is readable, encrypting into the socket when there
// is something to send.
//
// The alternative it replaces bridged every TLS connection through a socket
// pair with two goroutines copying across it: every message crossed four
// extra system calls and two goroutine wake-ups, and each connection held two
// stacks and two 32 KiB copy buffers. With the proxy on its own host, TLS to
// PostgreSQL is the normal case, not the exception, so that cost landed on
// every query.
//
// Nothing here is safe for concurrent use, and nothing needs to be: once taken
// over it is touched only under the lock of the session holding the socket.
type handoff struct {
	// Conn is the real connection until the takeover, and closed after it.
	// Its address methods still answer from what it recorded.
	net.Conn

	// fd is the descriptor once taken over, and -1 before.
	fd int

	// pending is ciphertext the kernel would not take yet. A TLS record cannot
	// be half-written and then abandoned, so a write never fails for want of
	// room: what does not fit waits here, and the socket counts as backlogged
	// until it has gone.
	pending []byte

	// drained records that the last read emptied the socket, so the next one
	// would only be told so. The socket's next readiness event clears it.
	drained bool

	// blocking says the descriptor is in blocking mode with a timeout, for a
	// round trip the proxy makes off the event loop. A read then waits, and
	// running out of time is an error rather than a pause.
	blocking bool

	// ended records that the peer has closed. A short read no longer proves
	// the socket empty, because the end of the stream is still to be collected.
	ended bool
}

// newHandoff wraps a connection that TLS is about to be layered over.
func newHandoff(conn net.Conn) *handoff {
	return &handoff{Conn: conn, fd: -1}
}

// errWouldBlock is what a read returns when the socket has nothing more for
// now. crypto/tls keeps a partial record and stays usable after an error that
// says it is temporary, which is the whole of what lets an event loop drive it.
var errWouldBlock net.Error = wouldBlock{}

type wouldBlock struct{}

func (wouldBlock) Error() string   { return "pgproxy: socket would block" }
func (wouldBlock) Timeout() bool   { return true }
func (wouldBlock) Temporary() bool { return true }

// Read reads ciphertext for crypto/tls.
func (h *handoff) Read(b []byte) (int, error) {
	if h.fd < 0 {
		return h.Conn.Read(b)
	}
	if h.blocking {
		return fdStream(h.fd).Read(b)
	}
	if h.drained {
		return 0, errWouldBlock
	}
	for {
		n, err := syscall.Read(h.fd, b)
		switch {
		case err == syscall.EINTR:
			continue
		case err == syscall.EAGAIN:
			h.drained = true
			return 0, errWouldBlock
		case err != nil:
			return 0, err
		case n == 0:
			return 0, io.EOF
		}
		if n < len(b) && !h.ended {
			h.drained = true
		}
		return n, nil
	}
}

// Write takes ciphertext from crypto/tls. Whatever the kernel refuses is kept,
// in order, for flush.
func (h *handoff) Write(b []byte) (int, error) {
	if h.fd < 0 {
		return h.Conn.Write(b)
	}
	if h.blocking {
		return fdStream(h.fd).Write(b)
	}
	total := len(b)
	if len(h.pending) == 0 {
		n, err := writeSome(h.fd, b)
		if err != nil {
			return 0, err
		}
		b = b[n:]
	}
	if len(b) > 0 {
		h.pending = append(h.pending, b...)
	}
	return total, nil
}

// flush writes held ciphertext and reports whether none is left.
func (h *handoff) flush() (bool, error) {
	if len(h.pending) == 0 {
		return true, nil
	}
	n, err := writeSome(h.fd, h.pending)
	if err != nil {
		return false, err
	}
	if n < len(h.pending) {
		h.pending = h.pending[:copy(h.pending, h.pending[n:])]
		return false, nil
	}
	// Given back rather than kept: an idle connection should cost nothing,
	// and a backlog is the exception.
	h.pending = nil
	return true, nil
}

// backlogged reports ciphertext still waiting for the kernel.
func (h *handoff) backlogged() bool {
	return len(h.pending) > 0
}

// writeSome writes what the kernel will take now, which may be nothing.
func writeSome(fd int, b []byte) (int, error) {
	for {
		n, err := syscall.Write(fd, b)
		switch {
		case err == syscall.EINTR:
			continue
		case err == syscall.EAGAIN:
			return 0, nil
		case err != nil:
			return 0, err
		}
		return n, nil
	}
}

// SetDeadline and its kin are for the login. After the takeover the event loop
// never blocks, so there is nothing for a deadline to bound.
func (h *handoff) SetDeadline(t time.Time) error {
	if h.fd < 0 {
		return h.Conn.SetDeadline(t)
	}
	return nil
}

func (h *handoff) SetReadDeadline(t time.Time) error {
	if h.fd < 0 {
		return h.Conn.SetReadDeadline(t)
	}
	return nil
}

func (h *handoff) SetWriteDeadline(t time.Time) error {
	if h.fd < 0 {
		return h.Conn.SetWriteDeadline(t)
	}
	return nil
}

// Close closes the descriptor once taken over. The proxy closes descriptors
// itself, so this is only reached if crypto/tls closes the connection.
func (h *handoff) Close() error {
	if h.fd < 0 {
		return h.Conn.Close()
	}
	return nil
}

// secured reports the handoff under a TLS connection made by this package, and
// whether the connection is one the event loop can drive directly.
func secured(conn net.Conn) (*tls.Conn, *handoff, bool) {
	link, ok := conn.(*tls.Conn)
	if !ok {
		return nil, nil, false
	}
	wire, ok := link.NetConn().(*handoff)
	if !ok || wire.fd >= 0 || !isPlainSocket(wire.Conn) {
		return nil, nil, false
	}
	return link, wire, true
}
