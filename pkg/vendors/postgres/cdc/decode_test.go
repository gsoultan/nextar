// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cdc

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/replication"
	"github.com/gsoultan/nextar/pkg/gpool/cdc"
)

// The pgoutput decoding itself is caduceus's and is tested there. These tests
// cover what this vendor adds: turning a decoded change into a cdc.Event with
// the right positions, timestamp and operation.

var postgresEpoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func relationMessage(id uint32, namespace, name string, columns ...string) []byte {
	out := binary.BigEndian.AppendUint32([]byte{'R'}, id)
	out = append(append(out, namespace...), 0)
	out = append(append(out, name...), 0)
	out = append(out, 'd')
	out = binary.BigEndian.AppendUint16(out, uint16(len(columns)))
	for _, column := range columns {
		out = append(out, 0)
		out = append(append(out, column...), 0)
		out = binary.BigEndian.AppendUint32(out, 25)
		out = binary.BigEndian.AppendUint32(out, 0xFFFFFFFF)
	}
	return out
}

func beginMessage(final uint64, at time.Time) []byte {
	out := binary.BigEndian.AppendUint64([]byte{'B'}, final)
	out = binary.BigEndian.AppendUint64(out, uint64(at.Sub(postgresEpoch).Microseconds()))
	return binary.BigEndian.AppendUint32(out, 777)
}

// changeMessage is a row change whose new tuple is id = "1", email = NULL;
// a delete carries it as the old tuple instead.
func changeMessage(op byte, relation uint32) []byte {
	out := binary.BigEndian.AppendUint32([]byte{op}, relation)
	if op == 'D' {
		out = append(out, 'K')
	} else {
		out = append(out, 'N')
	}
	out = binary.BigEndian.AppendUint16(out, 2)
	out = binary.BigEndian.AppendUint32(append(out, 't'), 1)
	return append(out, '1', 'n')
}

func commitMessage(end uint64) []byte {
	out := binary.BigEndian.AppendUint64([]byte{'C', 0}, end-0x28)
	out = binary.BigEndian.AppendUint64(out, end)
	return binary.BigEndian.AppendUint64(out, 0)
}

// readerAt is a stream as the reader goroutine sees it, started from start.
func readerAt(start uint64) (*pgEventStream, *replication.Decoder) {
	return &pgEventStream{events: make(chan pendingEvent, 4), lastCommit: start}, replication.NewDecoder()
}

// feed decodes records in order and returns the events they make ready.
func feed(t *testing.T, s *pgEventStream, decoder *replication.Decoder, records ...[]byte) []pendingEvent {
	t.Helper()
	var ready []pendingEvent
	for _, record := range records {
		pending, ok, err := s.decode(record, decoder)
		if err != nil {
			t.Fatalf("decode(%q) = %v", record[0], err)
		}
		if ok {
			ready = append(ready, pending)
		}
	}
	return ready
}

// Only a commit's end may be confirmed. Each change used to carry its own
// record's end as the position to confirm, and pgoutput sends transactions in
// commit order: once two interleaved, confirming the first one's changes made
// the server skip the second on the next start, though it was never
// delivered. Now a change carries nothing to confirm except the last of its
// transaction, which waits for the Commit and carries the commit's end.
func TestDecodeConfirmsOnlyAtCommit(t *testing.T) {
	t.Parallel()

	s, decoder := readerAt(0x50)
	at := time.Date(2026, 8, 8, 12, 0, 0, 0, time.UTC)
	ready := feed(t, s, decoder, beginMessage(0x1_0000_00FF, at), relationMessage(7, "public", "users", "id", "email"), changeMessage('I', 7))
	if len(ready) != 0 || !s.inTx || !s.hasHeld {
		t.Fatalf("one change in: ready %d, inTx %v, held %v; want the change held", len(ready), s.inTx, s.hasHeld)
	}
	ready = feed(t, s, decoder, changeMessage('U', 7))
	if len(ready) != 1 || ready[0].lsn != 0 || ready[0].event.Op != cdc.OpInsert || ready[0].event.Position != "0/50" {
		t.Fatalf("second change in: %+v; want the first, confirming nothing, resuming at the start", ready)
	}
	ready = feed(t, s, decoder, commitMessage(0x1_0000_0200))
	if len(ready) != 1 || ready[0].lsn != 0x1_0000_0200 || ready[0].event.Op != cdc.OpUpdate || ready[0].event.Position != "1/200" {
		t.Fatalf("commit in: %+v; want the last change carrying the commit's end", ready)
	}
	event := ready[0].event
	if event.Transaction != "1/FF" || !event.Timestamp.Equal(at) || s.inTx || s.hasHeld {
		t.Errorf("Transaction %s, Timestamp %s, inTx %v, held %v", event.Transaction, event.Timestamp, s.inTx, s.hasHeld)
	}
	// The next transaction's changes resume from this commit.
	ready = feed(t, s, decoder, beginMessage(0x1_0000_0300, at), changeMessage('D', 7), changeMessage('I', 7))
	if len(ready) != 1 || ready[0].event.Position != "1/200" || ready[0].lsn != 0 {
		t.Fatalf("next transaction: %+v", ready)
	}
}

// A transaction with nothing for the consumer still moves the confirmed
// position: at once when nothing is in flight, or by a marker the consumer
// never sees, in order after what is.
func TestEmptyTransactionConfirmsInOrder(t *testing.T) {
	t.Parallel()

	s, decoder := readerAt(0)
	if ready := feed(t, s, decoder, beginMessage(0x100, time.Now()), commitMessage(0x200)); len(ready) != 0 || s.flushed.Load() != 0x200 {
		t.Fatalf("drained: ready %v, flushed %x; want flushed 200 at once", ready, s.flushed.Load())
	}
	s.pushed.Store(1)
	ready := feed(t, s, decoder, beginMessage(0x300, time.Now()), commitMessage(0x400))
	if len(ready) != 1 || !ready[0].marker || ready[0].lsn != 0x400 || s.flushed.Load() != 0x200 {
		t.Fatalf("in flight: ready %+v, flushed %x; want a marker for 400", ready, s.flushed.Load())
	}
}

// A keepalive between a Begin and its Commit reports a server end past that
// commit. Confirming it there would skip the transaction's held-back change.
func TestCatchUpWaitsForATransactionStillArriving(t *testing.T) {
	t.Parallel()

	s, decoder := readerAt(0)
	feed(t, s, decoder, relationMessage(7, "public", "users", "id", "email"), beginMessage(0x100, time.Now()))
	s.catchUp(0x900)
	if s.flushed.Load() != 0 {
		t.Fatalf("flushed %x mid-transaction", s.flushed.Load())
	}
	feed(t, s, decoder, changeMessage('I', 7))
	s.inTx = false // even were the Begin missed, a held change still blocks it
	s.catchUp(0x900)
	if s.flushed.Load() != 0 {
		t.Fatalf("flushed %x with a change held", s.flushed.Load())
	}
}

func TestDecodeMapsEveryOperation(t *testing.T) {
	t.Parallel()

	for op, want := range map[byte]cdc.Op{'I': cdc.OpInsert, 'U': cdc.OpUpdate, 'D': cdc.OpDelete} {
		s, decoder := readerAt(0)
		ready := feed(t, s, decoder, relationMessage(7, "public", "users", "id", "email"), changeMessage(op, 7), commitMessage(0x100))
		if len(ready) != 1 || ready[0].event.Op != want {
			t.Errorf("%c: %+v; want %v", op, ready, want)
		}
	}
	s, decoder := readerAt(0)
	if ready := feed(t, s, decoder, changeMessage('I', 9)); len(ready) != 0 || s.hasHeld {
		t.Errorf("unknown relation: %+v; want skipped", ready)
	}
}

func TestOpString(t *testing.T) {
	t.Parallel()

	tests := map[cdc.Op]string{
		cdc.OpInsert: "INSERT",
		cdc.OpUpdate: "UPDATE",
		cdc.OpDelete: "DELETE",
		cdc.Op(99):   "UNKNOWN",
	}
	for op, want := range tests {
		if got := op.String(); got != want {
			t.Errorf("Op(%d).String() = %q, want %q", op, got, want)
		}
	}
}

// The stream is bytes from the network. No input may panic the reader
// goroutine, whose panic would take the consumer's whole process down.
func FuzzDecodeRecord(f *testing.F) {
	f.Add(beginMessage(1, time.Now()))
	f.Add(relationMessage(7, "public", "users", "id", "email"))
	f.Add(changeMessage('U', 7))
	f.Add(commitMessage(0x100))
	f.Fuzz(func(t *testing.T, record []byte) {
		s, decoder := readerAt(0)
		_, _, _ = s.decode(relationMessage(7, "public", "users", "id", "email"), decoder)
		_, _, _ = s.decode(record, decoder)
	})
}
