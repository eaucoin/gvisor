// Copyright 2024 The gVisor Authors.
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

package aio

import (
	"bytes"
	"io"
	"os"
	"runtime"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/bitmap"
	"gvisor.dev/gvisor/pkg/gomaxprocs"
	"gvisor.dev/gvisor/pkg/rand"
)

func testRead(t *testing.T, newQueue func(cap int) (Queue, error)) {
	// Create a temp file.
	testFile, err := os.CreateTemp(t.TempDir(), "aio_test_read")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer testFile.Close()
	defer os.Remove(testFile.Name())

	// Create random data.
	const chunkSize = 4096
	const dataLen = 1024 * chunkSize
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	// Write data to the file using sync writes.
	if _, err := testFile.Write(data); err != nil {
		t.Fatalf("failed to write temp file: %v", err)
	}

	// Read data from the file using async reads.
	q, err := newQueue(8)
	if err != nil {
		t.Fatalf("failed to create Queue: %v", err)
	}
	defer q.Destroy()
	qavail := q.Cap()
	off := int64(0)
	fd := int32(testFile.Fd())
	buf := make([]byte, dataLen)
	added := 0
	done := 0
	var cs []Completion
	for done < dataLen {
		for qavail > 0 && added < dataLen {
			Read(q, 0 /* id */, fd, off, buf[added:added+chunkSize])
			qavail--
			off += chunkSize
			added += chunkSize
		}
		cs, err := q.Wait(cs[:0], 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("Queue.Wait failed: %v", err)
		}
		for _, c := range cs {
			if err := c.Err(); err != nil {
				t.Fatalf("Queue returned completion with error: %v", err)
			}
			if c.Result != chunkSize {
				t.Fatalf("Queue returned completion of %d bytes, want %d", c.Result, chunkSize)
			}
			qavail++
			done += chunkSize
		}
	}
	if !bytes.Equal(data, buf) {
		t.Errorf("bytes differ")
	}
}

func testReadv(t *testing.T, newQueue func(cap int) (Queue, error)) {
	// Create a temp file.
	testFile, err := os.CreateTemp(t.TempDir(), "aio_test_readv")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer testFile.Close()
	defer os.Remove(testFile.Name())

	// Create random data.
	const chunkSize = 4096
	const dataLen = 1024 * chunkSize
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	// Write data to the file using sync writes.
	if _, err := testFile.Write(data); err != nil {
		t.Fatalf("failed to write temp file: %v", err)
	}

	// Read data from the file using async vectored reads.
	q, err := newQueue(8)
	if err != nil {
		t.Fatalf("failed to create Queue: %v", err)
	}
	defer q.Destroy()
	qavail := q.Cap()
	iovecsData := make([][2]unix.Iovec, qavail)
	iovecsBusy := bitmap.New(uint32(qavail))
	off := int64(0)
	fd := int32(testFile.Fd())
	buf := make([]byte, dataLen)
	added := 0
	done := 0
	var cs []Completion
	for done < dataLen {
		for qavail > 0 && added < dataLen {
			id, err := iovecsBusy.FirstZero(0)
			if err != nil {
				t.Fatalf("all iovecs busy with qavail=%d", qavail)
			}
			iovecsBusy.Add(id)
			iovecs := &iovecsData[id]
			iovecs[0].Base = &buf[added]
			iovecs[0].Len = chunkSize
			iovecs[1].Base = &buf[added+chunkSize]
			iovecs[1].Len = chunkSize
			Readv(q, uint64(id), fd, off, iovecs[:])
			qavail--
			off += 2 * chunkSize
			added += 2 * chunkSize
		}
		cs, err := q.Wait(cs[:0], 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("Queue.Wait failed: %v", err)
		}
		for _, c := range cs {
			if err := c.Err(); err != nil {
				t.Fatalf("Queue returned completion with error: %v", err)
			}
			if c.Result != 2*chunkSize {
				t.Fatalf("Queue returned completion of %d bytes, want %d", c.Result, 2*chunkSize)
			}
			qavail++
			iovecsBusy.Remove(uint32(c.ID))
			done += 2 * chunkSize
		}
	}
	if !bytes.Equal(data, buf) {
		t.Errorf("bytes differ")
	}
}

func testWrite(t *testing.T, newQueue func(cap int) (Queue, error)) {
	// Create a temp file.
	testFile, err := os.CreateTemp(t.TempDir(), "aio_test_write")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer testFile.Close()
	defer os.Remove(testFile.Name())

	// Create random data.
	const chunkSize = 4096
	const dataLen = 1024 * chunkSize
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	// Write data to the file using async writes.
	q, err := newQueue(8)
	if err != nil {
		t.Fatalf("failed to create Queue: %v", err)
	}
	defer q.Destroy()
	qavail := q.Cap()
	off := int64(0)
	fd := int32(testFile.Fd())
	added := 0
	done := 0
	var cs []Completion
	for done < dataLen {
		for qavail > 0 && added < dataLen {
			Write(q, 0 /* id */, fd, off, data[added:added+chunkSize])
			qavail--
			off += chunkSize
			added += chunkSize
		}
		cs, err := q.Wait(cs[:0], 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("Queue.Wait failed: %v", err)
		}
		for _, c := range cs {
			if err := c.Err(); err != nil {
				t.Fatalf("Queue returned completion with error: %v", err)
			}
			if c.Result != chunkSize {
				t.Fatalf("Queue returned completion of %d bytes, want %d", c.Result, chunkSize)
			}
			qavail++
			done += chunkSize
		}
	}

	// Read data from the file using sync reads.
	buf := make([]byte, dataLen)
	if n, err := io.ReadFull(testFile, buf); err != nil {
		t.Fatalf("failed to read temp file after %d bytes: %v", n, err)
	}
	if !bytes.Equal(data, buf) {
		t.Errorf("bytes differ")
	}
}

func testWritev(t *testing.T, newQueue func(cap int) (Queue, error)) {
	// Create a temp file.
	testFile, err := os.CreateTemp(t.TempDir(), "aio_test_writev")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer testFile.Close()
	defer os.Remove(testFile.Name())

	// Create random data.
	const chunkSize = 4096
	const dataLen = 1024 * chunkSize
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	// Write data to the file using async vectored writes.
	q, err := newQueue(8)
	if err != nil {
		t.Fatalf("failed to create Queue: %v", err)
	}
	defer q.Destroy()
	qavail := q.Cap()
	iovecsData := make([][2]unix.Iovec, qavail)
	iovecsBusy := bitmap.New(uint32(qavail))
	off := int64(0)
	fd := int32(testFile.Fd())
	added := 0
	done := 0
	var cs []Completion
	for done < dataLen {
		for qavail > 0 && added < dataLen {
			id, err := iovecsBusy.FirstZero(0)
			if err != nil {
				t.Fatalf("all iovecs busy with qavail=%d", qavail)
			}
			iovecsBusy.Add(id)
			iovecs := &iovecsData[id]
			iovecs[0].Base = &data[added]
			iovecs[0].Len = chunkSize
			iovecs[1].Base = &data[added+chunkSize]
			iovecs[1].Len = chunkSize
			Writev(q, uint64(id), fd, off, iovecs[:])
			qavail--
			off += 2 * chunkSize
			added += 2 * chunkSize
		}
		cs, err := q.Wait(cs[:0], 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("Queue.Wait failed: %v", err)
		}
		for _, c := range cs {
			if err := c.Err(); err != nil {
				t.Fatalf("Queue returned completion with error: %v", err)
			}
			if c.Result != 2*chunkSize {
				t.Fatalf("Queue returned completion of %d bytes, want %d", c.Result, 2*chunkSize)
			}
			qavail++
			iovecsBusy.Remove(uint32(c.ID))
			done += 2 * chunkSize
		}
	}

	// Read data from the file using sync reads.
	buf := make([]byte, dataLen)
	if n, err := io.ReadFull(testFile, buf); err != nil {
		t.Fatalf("failed to read temp file after %d bytes: %v", n, err)
	}
	if !bytes.Equal(data, buf) {
		t.Errorf("bytes differ")
	}
}

func testQueue(t *testing.T, newQueue func(cap int) (Queue, error)) {
	t.Run("Read", func(t *testing.T) {
		t.Helper()
		t.Parallel()
		testRead(t, newQueue)
	})
	t.Run("Readv", func(t *testing.T) {
		t.Helper()
		t.Parallel()
		testReadv(t, newQueue)
	})
	t.Run("Write", func(t *testing.T) {
		t.Helper()
		t.Parallel()
		testWrite(t, newQueue)
	})
	t.Run("Writev", func(t *testing.T) {
		t.Helper()
		t.Parallel()
		testWritev(t, newQueue)
	})
}

func TestGoQueue(t *testing.T) {
	testQueue(t, func(cap int) (Queue, error) {
		q := NewGoQueue(cap)
		return q, nil
	})
}

// TestLimitedGoQueue checks reads and writes by queues that share a limit.
func TestLimitedGoQueue(t *testing.T) {
	limit := make(chan struct{}, 2)
	testQueue(t, func(cap int) (Queue, error) {
		return NewLimitedGoQueue(cap, limit), nil
	})
}

// TestLimitedGoQueueSharedLimit checks that an operation waits for operations
// of other queues that hold the shared limit.
func TestLimitedGoQueueSharedLimit(t *testing.T) {
	limit := make(chan struct{}, 1)
	q1 := NewLimitedGoQueue(1, limit)
	defer q1.Destroy()
	q2 := NewLimitedGoQueue(1, limit)
	defer q2.Destroy()

	// Block an operation of q1 in a read from an empty pipe. preadv2(2) with
	// offset -1 reads from a pipe like readv(2).
	var fds [2]int
	if err := unix.Pipe2(fds[:], unix.O_CLOEXEC); err != nil {
		t.Fatalf("pipe2 failed: %v", err)
	}
	defer unix.Close(fds[0])
	// Closing the write end ends the read if the test fails before writing.
	defer unix.Close(fds[1])
	buf := make([]byte, 1)
	Readv(q1, 0, int32(fds[0]), -1, []unix.Iovec{{Base: &buf[0], Len: 1}})
	for deadline := time.Now().Add(10 * time.Second); len(limit) == 0; {
		if time.Now().After(deadline) {
			t.Fatalf("q1's read does not hold the limit")
		}
		time.Sleep(time.Millisecond)
	}

	f, err := os.CreateTemp(t.TempDir(), "aio_test_limit")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer f.Close()
	Write(q2, 0, int32(f.Fd()), 0, []byte{1})
	time.Sleep(100 * time.Millisecond)
	if cs, err := q2.Wait(nil, 0); err != nil || len(cs) != 0 {
		t.Fatalf("q2.Wait() = %v, %v while q1 holds the limit, want no completions", cs, err)
	}

	// A queue whose worker waits for the limit can be destroyed.
	q3 := NewLimitedGoQueue(1, limit)
	Write(q3, 0, int32(f.Fd()), 1, []byte{1})
	for deadline := time.Now().Add(10 * time.Second); len(q3.requests) != 0; {
		if time.Now().After(deadline) {
			t.Fatalf("q3's worker does not take its request")
		}
		time.Sleep(time.Millisecond)
	}
	destroyed := make(chan struct{})
	go func() {
		q3.Destroy()
		close(destroyed)
	}()
	select {
	case <-destroyed:
	case <-time.After(10 * time.Second):
		t.Fatalf("q3.Destroy() does not return while q1 holds the limit")
	}

	if _, err := unix.Write(fds[1], []byte{1}); err != nil {
		t.Fatalf("write to pipe failed: %v", err)
	}
	for _, q := range []*GoQueue{q1, q2} {
		cs, err := q.Wait(nil, 1)
		if err != nil {
			t.Fatalf("Wait failed: %v", err)
		}
		if len(cs) != 1 || cs[0].Result != 1 {
			t.Errorf("Wait() = %v, want one completion of 1 byte", cs)
		}
	}
}

// TestLimitedGoQueueConcurrency checks that a queue executes as many
// operations at a time as its limit allows.
func TestLimitedGoQueueConcurrency(t *testing.T) {
	limit := make(chan struct{}, 2)
	q := NewLimitedGoQueue(2, limit)
	defer q.Destroy()

	// Block both operations in reads from empty pipes.
	var pipes [2][2]int
	bufs := make([]byte, len(pipes))
	for i := range pipes {
		if err := unix.Pipe2(pipes[i][:], unix.O_CLOEXEC); err != nil {
			t.Fatalf("pipe2 failed: %v", err)
		}
		defer unix.Close(pipes[i][0])
		// Closing the write end ends the read if the test fails before writing.
		defer unix.Close(pipes[i][1])
		Readv(q, uint64(i), int32(pipes[i][0]), -1, []unix.Iovec{{Base: &bufs[i], Len: 1}})
	}
	for deadline := time.Now().Add(10 * time.Second); len(limit) != len(pipes); {
		if time.Now().After(deadline) {
			t.Fatalf("%d operations execute, want %d", len(limit), len(pipes))
		}
		time.Sleep(time.Millisecond)
	}

	for i := range pipes {
		if _, err := unix.Write(pipes[i][1], []byte{1}); err != nil {
			t.Fatalf("write to pipe failed: %v", err)
		}
	}
	cs, err := q.Wait(nil, len(pipes))
	if err != nil {
		t.Fatalf("Wait failed: %v", err)
	}
	for _, c := range cs {
		if c.Result != 1 {
			t.Errorf("operation %d completed with result %d, want 1", c.ID, c.Result)
		}
	}
}

// TestSerialGoQueue checks serial reads and writes with queued operations.
func TestSerialGoQueue(t *testing.T) {
	testQueue(t, func(cap int) (Queue, error) {
		return NewSerialGoQueue(cap), nil
	})
}

// TestGoQueueGOMAXPROCS checks CPU budgets across overlapping queue lifetimes.
func TestGoQueueGOMAXPROCS(t *testing.T) {
	initial := runtime.GOMAXPROCS(0)
	t.Cleanup(func() {
		gomaxprocs.SetBase(initial)
	})

	check := func(want int) {
		t.Helper()
		if got := runtime.GOMAXPROCS(0); got != want {
			t.Fatalf("GOMAXPROCS = %d, want %d", got, want)
		}
	}

	gomaxprocs.SetBase(2)
	check(2)
	readers := []*GoQueue{NewGoQueue(1), NewGoQueue(8)}
	check(2)
	serial := NewSerialGoQueue(8)
	check(3)
	readers = append(readers, NewGoQueue(8))
	check(3)
	otherSerial := NewSerialGoQueue(8)
	check(4)
	for _, q := range readers {
		q.Destroy()
		check(4)
	}
	serial.Destroy()
	check(3)
	otherSerial.Destroy()
	check(2)
}

// TestGoQueueWaitOr checks that GoQueue.WaitOr returns when its wake channel
// is readable, without waiting for an inflight operation, and otherwise when
// the operation completes.
func TestGoQueueWaitOr(t *testing.T) {
	var fds [2]int
	if err := unix.Pipe(fds[:]); err != nil {
		t.Fatalf("Pipe failed: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	q := NewGoQueue(1)
	defer q.Destroy()
	// A read at the current offset of the pipe's empty read end blocks until
	// the pipe has data.
	buf := make([]byte, 8)
	Readv(q, 7 /* id */, int32(fds[0]), -1 /* off */, []unix.Iovec{{Base: &buf[0], Len: uint64(len(buf))}})

	wake := make(chan struct{}, 1)
	wake <- struct{}{}
	if cs := q.WaitOr(nil, wake); len(cs) != 0 {
		t.Fatalf("WaitOr with wake readable returned %v, want no completions", cs)
	}
	if len(wake) != 0 {
		t.Fatalf("WaitOr did not receive from wake")
	}

	if _, err := unix.Write(fds[1], []byte("complete")); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	cs := q.WaitOr(nil, wake)
	if len(cs) != 1 || cs[0].ID != 7 || cs[0].Result != int64(len(buf)) {
		t.Fatalf("WaitOr returned %v, want the completion of read 7 of %d bytes", cs, len(buf))
	}
	if string(buf) != "complete" {
		t.Errorf("read %q, want %q", buf, "complete")
	}
}
