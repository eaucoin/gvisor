// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package stateio

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/rand"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
)

func TestFDWriterDoubleClose(t *testing.T) {
	var fds [2]int
	if err := unix.Pipe(fds[:]); err != nil {
		t.Fatalf("Pipe failed: %v", err)
	}
	readFD := fds[0]
	writeFD := fds[1]

	defer unix.Close(readFD)

	// NewFDWriter takes ownership of writeFD.
	w := NewFDWriter(int32(writeFD), 4096, 1, 1)

	// First close should succeed.
	if err := w.Close(); err != nil {
		t.Fatalf("First Close() failed: %v", err)
	}

	// Second close should also succeed (idempotent) and not return EBADF.
	if err := w.Close(); err != nil {
		t.Fatalf("Second Close() failed: %v", err)
	}
}

func TestFDWriter(t *testing.T) {
	for _, direct := range []bool{false, true} {
		t.Run(fmt.Sprintf("direct=%t", direct), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "file")
			flags := unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL | unix.O_CLOEXEC
			if direct {
				flags |= unix.O_DIRECT
			}
			fd, err := unix.Open(path, flags, 0600)
			if direct && errors.Is(err, unix.EINVAL) {
				t.Skipf("O_DIRECT is not supported in %q", filepath.Dir(path))
			}
			if err != nil {
				t.Fatalf("open(%q) failed: %v", path, err)
			}

			// Page-aligned writes, like those of async page saving.
			chunkSize := 4 * os.Getpagesize()
			dataLen := 256 * chunkSize
			// O_DIRECT needs aligned source buffers.
			data, err := unix.Mmap(-1, 0, dataLen, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
			if err != nil {
				t.Fatalf("mmap failed: %v", err)
			}
			defer unix.Munmap(data)
			if _, err := rand.Read(data); err != nil {
				t.Fatalf("rand.Read failed: %v", err)
			}

			// More parallel writes than directWrites allows.
			maxParallel := 2 * cap(directWrites)
			w := NewFDWriter(int32(fd), uint64(2*chunkSize), 2, maxParallel)
			defer w.Close()
			if got := w.MaxParallel(); got != maxParallel {
				t.Fatalf("FDWriter.MaxParallel() = %d, want %d", got, maxParallel)
			}
			// Reserve only part of the data, so that writes also extend the
			// file beyond reservations.
			w.Reserve(uint64(dataLen / 2))
			inflight := make([]bool, maxParallel)
			numInflight := 0
			off := 0
			done := 0
			var cs []Completion
			for done < dataLen {
				for id := 0; id < maxParallel && off < dataLen; id++ {
					if inflight[id] {
						continue
					}
					inflight[id] = true
					numInflight++
					if id%2 == 0 {
						w.AddWrite(id, nil, memmap.FileRange{}, data[off:off+2*chunkSize])
					} else {
						w.AddWritev(id, uint64(2*chunkSize), nil, nil, []unix.Iovec{
							{Base: &data[off], Len: uint64(chunkSize)},
							{Base: &data[off+chunkSize], Len: uint64(chunkSize)},
						})
					}
					off += 2 * chunkSize
				}
				cs, err = w.Wait(cs[:0], 1 /* minCompletions */)
				if err != nil {
					t.Fatalf("FDWriter.Wait failed: %v", err)
				}
				for _, c := range cs {
					if c.Err != nil {
						t.Fatalf("FDWriter returned completion with error: %v", c.Err)
					}
					if c.N != uint64(2*chunkSize) {
						t.Fatalf("FDWriter returned completion of %d bytes, want %d", c.N, 2*chunkSize)
					}
					if !inflight[c.ID] {
						t.Fatalf("FDWriter returned completion for ID %d, which is not inflight", c.ID)
					}
					inflight[c.ID] = false
					numInflight--
					done += 2 * chunkSize
				}
			}
			if numInflight != 0 {
				t.Fatalf("%d writes are still inflight after all data was written", numInflight)
			}
			if err := w.Finalize(); err != nil {
				t.Fatalf("FDWriter.Finalize failed: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("FDWriter.Close failed: %v", err)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("os.ReadFile failed: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Errorf("file contents differ from written data (got %d bytes, want %d)", len(got), len(data))
			}
		})
	}
}

// TestFDWriterFileSizeLimit checks writes to an O_DIRECT file that can't be
// extended in advance, and the continuation of short writes.
func TestFDWriterFileSizeLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC|unix.O_DIRECT, 0600)
	if errors.Is(err, unix.EINVAL) {
		t.Skipf("O_DIRECT is not supported in %q", filepath.Dir(path))
	}
	if err != nil {
		t.Fatalf("open(%q) failed: %v", path, err)
	}
	pageSize := os.Getpagesize()
	// O_DIRECT needs aligned source buffers.
	data, err := unix.Mmap(-1, 0, 3*pageSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
	if err != nil {
		t.Fatalf("mmap failed: %v", err)
	}
	defer unix.Munmap(data)
	w := NewFDWriter(int32(fd), uint64(2*pageSize), 2, 2 /* maxParallel */)
	defer w.Close()

	// Writes beyond RLIMIT_FSIZE fail with EFBIG. (Go programs catch
	// SIGXFSZ and take no action.) RLIMIT_FSIZE also applies to the test's
	// output, so restore it before checking results.
	var cs1, cs2 []Completion
	var err1, err2 error
	func() {
		var old unix.Rlimit
		if err1 = unix.Getrlimit(unix.RLIMIT_FSIZE, &old); err1 != nil {
			return
		}
		if err1 = unix.Setrlimit(unix.RLIMIT_FSIZE, &unix.Rlimit{Cur: uint64(2 * pageSize), Max: old.Max}); err1 != nil {
			return
		}
		defer func() {
			if err := unix.Setrlimit(unix.RLIMIT_FSIZE, &old); err != nil {
				t.Errorf("failed to restore RLIMIT_FSIZE: %v", err)
			}
		}()

		// Pre-extension to the reserved size fails, but the write itself
		// stays within the limit.
		w.Reserve(uint64(3 * pageSize))
		w.AddWrite(0, nil, memmap.FileRange{}, data[:pageSize])
		if cs1, err1 = w.Wait(nil, 1 /* minCompletions */); err1 != nil {
			return
		}
		// Only the first page of this write is within the limit.
		w.AddWritev(1, uint64(2*pageSize), nil, nil, []unix.Iovec{
			{Base: &data[pageSize], Len: uint64(pageSize)},
			{Base: &data[2*pageSize], Len: uint64(pageSize)},
		})
		cs2, err2 = w.Wait(nil, 1 /* minCompletions */)
	}()
	if err1 != nil || err2 != nil {
		t.Fatalf("got errors %v, %v", err1, err2)
	}
	if want := []Completion{{ID: 0, N: uint64(pageSize)}}; !reflect.DeepEqual(cs1, want) {
		t.Errorf("first Wait returned %+v, want %+v", cs1, want)
	}
	if want := []Completion{{ID: 1, N: uint64(pageSize), Err: unix.EFBIG}}; !reflect.DeepEqual(cs2, want) {
		t.Errorf("second Wait returned %+v, want %+v", cs2, want)
	}
}
