// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"time"
)

// listenUnix binds a unix socket at path.
//
// A socket file with nothing behind it — left by a pooler that was killed, or
// stopped so this proxy could take its place — is removed first, as PostgreSQL
// does with its own. One that still answers belongs to a running process, and is
// left alone: taking it would cut that process's clients off without a word.
// Anything at path that is not a socket is never removed.
func listenUnix(path string) (net.Listener, error) {
	listener, err := net.Listen("unix", path)
	if err == nil || !errors.Is(err, syscall.EADDRINUSE) {
		return listener, err
	}
	info, statErr := os.Lstat(path)
	if statErr != nil || info.Mode()&os.ModeSocket == 0 {
		return nil, err
	}
	if conn, dialErr := net.DialTimeout("unix", path, time.Second); dialErr == nil {
		_ = conn.Close()
		return nil, fmt.Errorf("pgproxy: something is already listening on %s", path)
	}
	if err := os.Remove(path); err != nil {
		return nil, err
	}
	return net.Listen("unix", path)
}
