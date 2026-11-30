package wal

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
)

// RLIMIT_FSIZE affects the whole process. Keep it in a subprocess so this test
// cannot change the file-size limit of other tests (including parallel tests).
func TestWAL_WriteAfterShortWrite(t *testing.T) {
	if os.Getenv("WAL_SHORT_WRITE_HELPER") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestWAL_WriteAfterShortWrite$", "-test.v")
		cmd.Env = append(os.Environ(), "WAL_SHORT_WRITE_HELPER=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("short-write subprocess: %v\n%s", err, output)
		}
		return
	}
	for _, batch := range []bool{false, true} {
		for _, seedSize := range []int{63, blockSize - chunkHeaderSize - 2} {
			for _, partial := range []int{0, 5, 4096, blockSize + 3} {
				name := "batch=" + strconv.FormatBool(batch) + "/seed=" + strconv.Itoa(seedSize) + "/partial=" + strconv.Itoa(partial)
				t.Run(name, func(t *testing.T) {
					options := DefaultOptions
					options.DirPath = t.TempDir()
					w, err := Open(options)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = w.Close() })
					seed := bytes.Repeat([]byte("s"), seedSize)
					if _, err = w.Write(seed); err != nil {
						t.Fatal(err)
					}
					originalSize := w.activeSegment.Size()
					var limit syscall.Rlimit
					if err = syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
						t.Fatal(err)
					}
					limited := limit
					limited.Cur = uint64(originalSize) + uint64(partial)
					if err = syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limited); err != nil {
						t.Fatal(err)
					}
					failedValue := bytes.Repeat([]byte("f"), 2*blockSize)
					if batch {
						w.PendingWrites([]byte("uncommitted first record"))
						w.PendingWrites(failedValue)
						_, err = w.WriteAll()
					} else {
						_, err = w.Write(failedValue)
					}
					if restoreErr := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); restoreErr != nil {
						t.Fatal(restoreErr)
					}
					if !errors.Is(err, io.ErrShortWrite) && !errors.Is(err, syscall.EFBIG) {
						t.Fatalf("expected a real file-size-limit write failure, got %v", err)
					}
					stat, err := w.activeSegment.fd.Stat()
					if err != nil {
						t.Fatal(err)
					}
					if stat.Size() != originalSize || w.activeSegment.Size() != originalSize {
						t.Fatalf("failed write left disk size %d, logical size %d; want both %d", stat.Size(), w.activeSegment.Size(), originalSize)
					}
					// A shorter retry must not retain fragments of the failed write.
					after := []byte("acknowledged after the failure")
					pos, err := w.Write(after)
					if err != nil {
						t.Fatal(err)
					}
					value, err := w.Read(pos)
					if err != nil || !bytes.Equal(value, after) {
						t.Fatalf("read acknowledged retry = %q, %v", value, err)
					}
					if err = w.Close(); err != nil {
						t.Fatal(err)
					}
					w, err = Open(options)
					if err != nil {
						t.Fatal(err)
					}
					reader := w.NewReader()
					for _, expected := range [][]byte{seed, after} {
						value, _, err = reader.Next()
						if err != nil || !bytes.Equal(value, expected) {
							t.Fatalf("replayed record length %d, error %v; expected length %d", len(value), err, len(expected))
						}
					}
					if _, _, err = reader.Next(); err != io.EOF {
						t.Fatalf("failed write survived replay: %v", err)
					}
				})
			}
		}
	}
}
