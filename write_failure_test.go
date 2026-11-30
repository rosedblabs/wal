package wal

import (
	"bytes"
	"os"
	"testing"
)

func TestWAL_WriteFailureWithoutRollback(t *testing.T) {
	options := DefaultOptions
	options.DirPath = t.TempDir()
	w, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	seed := []byte("existing acknowledged record")
	pos, err := w.Write(seed)
	if err != nil {
		t.Fatal(err)
	}
	seg := w.activeSegment
	name := seg.fd.Name()
	if err = seg.fd.Close(); err != nil {
		t.Fatal(err)
	}
	// A read-only descriptor makes both Write and Truncate fail. The segment
	// must remain unwritable even if the descriptor subsequently recovers.
	seg.fd, err = os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := w.Write([]byte("failed write"))
	if writeErr == nil {
		t.Fatal("write to read-only descriptor succeeded")
	}
	if err = seg.fd.Close(); err != nil {
		t.Fatal(err)
	}
	seg.fd, err = os.OpenFile(name, os.O_RDWR|os.O_APPEND, fileModePerm)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		call func() error
	}{
		{"Write", func() error { _, err := w.Write([]byte("retry")); return err }},
		{"WriteAll", func() error {
			w.PendingWrites([]byte("retry batch"))
			_, err := w.WriteAll()
			return err
		}},
		{"Sync", w.Sync},
		{"OpenNewActiveSegment", w.OpenNewActiveSegment},
		{"automatic rotation", func() error {
			// Force the next write to try rotating away from the failed segment.
			w.options.SegmentSize = seg.Size() + 1
			_, err := w.Write([]byte("retry"))
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := test.call(); err != writeErr {
				t.Fatalf("got %v; want original failed rollback error %v", err, writeErr)
			}
		})
	}
	value, err := w.Read(pos)
	if err != nil || !bytes.Equal(value, seed) {
		t.Fatalf("existing record = %q, %v", value, err)
	}
	stat, err := seg.fd.Stat()
	if err != nil || stat.Size() != seg.Size() {
		t.Fatalf("failed retries changed the segment: %v, %v", stat, err)
	}
}
