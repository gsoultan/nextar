// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"io"
	"syscall"
)

// fdStream is a descriptor in blocking mode as an io.ReadWriter, for the few
// round trips the proxy makes on a pooled connection off the event loop.
// A timeout set on the socket surfaces as EAGAIN.
type fdStream int

func (fd fdStream) Read(b []byte) (int, error) {
	for {
		n, err := syscall.Read(int(fd), b)
		switch {
		case err == syscall.EINTR:
			continue
		case err != nil:
			return 0, err
		case n == 0:
			return 0, io.EOF
		}
		return n, nil
	}
}

// Write writes all of b, as an io.Writer must.
func (fd fdStream) Write(b []byte) (int, error) {
	written := 0
	for written < len(b) {
		n, err := syscall.Write(int(fd), b[written:])
		switch {
		case err == syscall.EINTR:
			continue
		case err != nil:
			return written, err
		}
		written += n
	}
	return written, nil
}
