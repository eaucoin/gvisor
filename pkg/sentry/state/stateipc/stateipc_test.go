// Copyright 2025 The gVisor Authors.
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

package stateipc

import (
	"bytes"
	"io"
	"io/fs"
	"math/bits"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/rand"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/unet"
	"gvisor.dev/gvisor/pkg/urpc"
)

// testParallel should be at least 32 so that a uint32 can be used as a bitset
// of in-use IDs.
const testParallel = 32

// testReadServer implements AsyncFileServerImpl by serving a single file from a
// byte slice.
type testReadServer struct {
	path         string
	data         []byte
	maxReadBytes uint64
}

// Destroy implements AsyncFileServerImpl.Destroy.
func (s *testReadServer) Destroy() {}

// OpenRead implements AsyncFileServerImpl.OpenRead.
func (s *testReadServer) OpenRead(path string) (stateio.AsyncReader, error) {
	if path == s.path {
		return stateio.NewIOReader(bytes.NewReader(s.data), s.maxReadBytes, 2 /* maxRanges */, testParallel), nil
	}
	return nil, fs.ErrNotExist
}

// OpenWrite implements AsyncFileServerImpl.OpenWrite.
func (s *testReadServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	panic("unexpected call to OpenWrite")
}

// testWriteServer implements AsyncFileServerImpl by writing a single file to a
// bytes.Buffer.
type testWriteServer struct {
	path          string
	buf           bytes.Buffer
	maxWriteBytes uint64
}

// Destroy implements AsyncFileServerImpl.Destroy.
func (s *testWriteServer) Destroy() {}

// OpenRead implements AsyncFileServerImpl.OpenRead.
func (s *testWriteServer) OpenRead(path string) (stateio.AsyncReader, error) {
	panic("unexpected call to OpenRead")
}

// OpenWrite implements AsyncFileServerImpl.OpenWrite.
func (s *testWriteServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	if path == s.path {
		return stateio.NewIOWriter(&s.buf, s.maxWriteBytes, 2 /* maxRanges */, testParallel), nil
	}
	return nil, fs.ErrNotExist
}

func TestRead(t *testing.T) {
	// Create random data.
	const testPath = "testfile"
	const chunkSize = 4096
	const dataLen = 1024 * chunkSize
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	// Create the destination file.
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestRead", dataLen)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)

	// Set up the server and client.
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(&testReadServer{
		path:         testPath,
		data:         data,
		maxReadBytes: chunkSize,
	})
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	// Open the file containing random data.
	ar, err := client.OpenRead(testPath)
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer ar.Close()

	// Read the file using async reads.
	df, err := ar.RegisterDestinationFD(memfd, uint64(dataLen), 0 /* discard */, nil)
	if err != nil {
		t.Fatalf("failed to register destination file: %v", err)
	}
	ids := uint32(0)
	off := 0
	done := 0
	var cs []stateio.Completion
	for done < dataLen {
		for ids != ^uint32(0) && off < dataLen {
			id := bits.TrailingZeros32(^ids)
			ids |= uint32(1) << id
			ar.AddRead(id, int64(off), df, memmap.FileRange{uint64(off), uint64(off) + chunkSize}, buf[off:off+chunkSize])
			off += chunkSize
		}
		cs, err := ar.Wait(cs[:0], 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("AsyncReader.Wait failed: %v", err)
		}
		for _, c := range cs {
			if c.Err != nil && c.Err != io.EOF {
				t.Fatalf("AsyncReader returned completion with error: %v", c.Err)
			}
			if c.N != chunkSize {
				t.Fatalf("AsyncReader returned completion of %d bytes, want %d", c.N, chunkSize)
			}
			ids &^= uint32(1) << c.ID
			done += chunkSize
		}
	}

	if !bytes.Equal(data, buf) {
		t.Errorf("bytes differ")
	}
}

func TestReadv(t *testing.T) {
	// Create random data.
	const testPath = "testfile"
	const chunkSize = 4096
	const dataLen = 1024 * chunkSize
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	// Create the destination file.
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestReadv", dataLen)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)

	// Set up the server and client.
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(&testReadServer{
		path:         testPath,
		data:         data,
		maxReadBytes: 2 * chunkSize,
	})
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	// Open the file containing random data.
	ar, err := client.OpenRead(testPath)
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer ar.Close()

	// Read the file using async vectorized reads.
	df, err := ar.RegisterDestinationFD(memfd, uint64(dataLen), 0 /* discard */, nil)
	if err != nil {
		t.Fatalf("failed to register destination file: %v", err)
	}
	ids := uint32(0)
	off := 0
	done := 0
	var cs []stateio.Completion
	for done < dataLen {
		for ids != ^uint32(0) && off < dataLen {
			id := bits.TrailingZeros32(^ids)
			ids |= uint32(1) << id
			frs := []memmap.FileRange{
				{uint64(off), uint64(off) + chunkSize},
				{uint64(off) + chunkSize, uint64(off) + 2*chunkSize},
			}
			iovecs := []unix.Iovec{
				{Base: &buf[off], Len: chunkSize},
				{Base: &buf[off+chunkSize], Len: chunkSize},
			}
			ar.AddReadv(id, int64(off), 2*chunkSize, df, frs, iovecs)
			off += 2 * chunkSize
		}
		cs, err := ar.Wait(cs[:0], 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("AsyncReader.Wait failed: %v", err)
		}
		for _, c := range cs {
			if c.Err != nil && c.Err != io.EOF {
				t.Fatalf("AsyncReader returned completion with error: %v", c.Err)
			}
			if c.N != 2*chunkSize {
				t.Fatalf("AsyncReader returned completion of %d bytes, want %d", c.N, 2*chunkSize)
			}
			ids &^= uint32(1) << c.ID
			done += 2 * chunkSize
		}
	}

	if !bytes.Equal(data, buf) {
		t.Errorf("bytes differ")
	}
}

// TestReadvDiscard checks that reads may write bytes that the client drops past
// the end of the destination file, up to the bytes registered to discard, and
// that those bytes do not reach the file.
func TestReadvDiscard(t *testing.T) {
	// Random data: chunks 0 and 2 are read into the destination file, chunks
	// 1 and 3 are discarded.
	const testPath = "testfile"
	const chunkSize = 4096
	const dataLen = 4 * chunkSize
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	// The destination file, of two chunks, then a chunk of bytes to discard.
	const fileLen = 2 * chunkSize
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestReadvDiscard", fileLen)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)
	discarded := make([]byte, chunkSize)

	// Set up the server and client.
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(&testReadServer{
		path:         testPath,
		data:         data,
		maxReadBytes: 2 * chunkSize,
	})
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	ar, err := client.OpenRead(testPath)
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer ar.Close()
	df, err := ar.RegisterDestinationFD(memfd, fileLen, chunkSize /* discard */, nil)
	if err != nil {
		t.Fatalf("failed to register destination file: %v", err)
	}

	discard := memmap.FileRange{Start: fileLen, End: fileLen + chunkSize}
	for i := 0; i < 2; i++ {
		frs := []memmap.FileRange{{Start: uint64(i) * chunkSize, End: uint64(i+1) * chunkSize}, discard}
		iovecs := []unix.Iovec{
			{Base: &buf[i*chunkSize], Len: chunkSize},
			{Base: &discarded[0], Len: chunkSize},
		}
		ar.AddReadv(i, int64(2*i*chunkSize), 2*chunkSize, df, frs, iovecs)
	}
	// Ranges past the bytes to discard, or across the end of the file, are
	// refused.
	ar.AddRead(2, 0, df, memmap.FileRange{Start: fileLen + chunkSize, End: fileLen + 2*chunkSize}, discarded)
	ar.AddRead(3, 0, df, memmap.FileRange{Start: chunkSize, End: fileLen + chunkSize}, discarded)
	cs, err := ar.Wait(nil, 4 /* minCompletions */)
	if err != nil {
		t.Fatalf("AsyncReader.Wait failed: %v", err)
	}
	for _, c := range cs {
		switch c.ID {
		case 0, 1:
			if c.N != 2*chunkSize || (c.Err != nil && c.Err != io.EOF) {
				t.Errorf("read %d completed with %d bytes, error %v; want %d bytes", c.ID, c.N, c.Err, 2*chunkSize)
			}
		default:
			if c.N != 0 || c.Err == nil {
				t.Errorf("read %d of an invalid range completed with %d bytes, error %v; want an error", c.ID, c.N, c.Err)
			}
		}
	}

	if !bytes.Equal(buf[:chunkSize], data[:chunkSize]) || !bytes.Equal(buf[chunkSize:], data[2*chunkSize:3*chunkSize]) {
		t.Errorf("destination file differs from chunks 0 and 2")
	}
	if !bytes.Equal(discarded, make([]byte, chunkSize)) {
		t.Errorf("the server wrote to the client's memory for discarded bytes")
	}
}

func TestWrite(t *testing.T) {
	// Create the source file and fill it with random data.
	const chunkSize = 4096
	const dataLen = 1024 * chunkSize
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestReadv", dataLen)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)
	_, _ = rand.Read(buf)

	// Set up the server and client.
	const testPath = "testfile"
	usrv := urpc.NewServer()
	tws := &testWriteServer{
		path:          testPath,
		maxWriteBytes: chunkSize,
	}
	server, err := NewAsyncFileServer(tws)
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	// Open the destination file.
	aw, err := client.OpenWrite(testPath)
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer aw.Close()

	// Write the file using async writes.
	sf, err := aw.RegisterSourceFD(memfd, uint64(dataLen), nil)
	if err != nil {
		t.Fatalf("failed to register source file: %v", err)
	}
	ids := uint32(0)
	off := 0
	done := 0
	var cs []stateio.Completion
	for done < dataLen {
		for ids != ^uint32(0) && off < dataLen {
			id := bits.TrailingZeros32(^ids)
			ids |= uint32(1) << id
			aw.AddWrite(id, sf, memmap.FileRange{uint64(off), uint64(off) + chunkSize}, buf[off:off+chunkSize])
			off += chunkSize
		}
		cs, err := aw.Wait(cs[:0], 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("AsyncWriter.Wait failed: %v", err)
		}
		for _, c := range cs {
			if c.Err != nil {
				t.Fatalf("AsyncWriter returned completion with error: %v", c.Err)
			}
			if c.N != chunkSize {
				t.Fatalf("AsyncWriter returned completion of %d bytes, want %d", c.N, chunkSize)
			}
			ids &^= uint32(1) << c.ID
			done += chunkSize
		}
	}
	if err := aw.Finalize(); err != nil {
		t.Fatalf("AsyncWriter.Finalize failed: %v", err)
	}

	if !bytes.Equal(buf, tws.buf.Bytes()) {
		t.Errorf("bytes differ")
	}
}

func TestWritev(t *testing.T) {
	// Create the source file and fill it with random data.
	const chunkSize = 4096
	const dataLen = 1024 * chunkSize
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestReadv", dataLen)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)
	_, _ = rand.Read(buf)

	// Set up the server and client.
	const testPath = "testfile"
	usrv := urpc.NewServer()
	tws := &testWriteServer{
		path:          testPath,
		maxWriteBytes: 2 * chunkSize,
	}
	server, err := NewAsyncFileServer(tws)
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	// Open the destination file.
	aw, err := client.OpenWrite(testPath)
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer aw.Close()

	// Write the file using async writes.
	sf, err := aw.RegisterSourceFD(memfd, uint64(dataLen), nil)
	if err != nil {
		t.Fatalf("failed to register source file: %v", err)
	}
	ids := uint32(0)
	off := 0
	done := 0
	var cs []stateio.Completion
	for done < dataLen {
		for ids != ^uint32(0) && off < dataLen {
			id := bits.TrailingZeros32(^ids)
			ids |= uint32(1) << id
			frs := []memmap.FileRange{
				{uint64(off), uint64(off) + chunkSize},
				{uint64(off) + chunkSize, uint64(off) + 2*chunkSize},
			}
			iovecs := []unix.Iovec{
				{Base: &buf[off], Len: chunkSize},
				{Base: &buf[off+chunkSize], Len: chunkSize},
			}
			aw.AddWritev(id, 2*chunkSize, sf, frs, iovecs)
			off += 2 * chunkSize
		}
		cs, err := aw.Wait(cs[:0], 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("AsyncWriter.Wait failed: %v", err)
		}
		for _, c := range cs {
			if c.Err != nil {
				t.Fatalf("AsyncWriter returned completion with error: %v", c.Err)
			}
			if c.N != 2*chunkSize {
				t.Fatalf("AsyncWriter returned completion of %d bytes, want %d", c.N, 2*chunkSize)
			}
			ids &^= uint32(1) << c.ID
			done += 2 * chunkSize
		}
	}
	if err := aw.Finalize(); err != nil {
		t.Fatalf("AsyncWriter.Finalize failed: %v", err)
	}

	if !bytes.Equal(buf, tws.buf.Bytes()) {
		t.Errorf("bytes differ")
	}
}

// testPipeReadServer implements AsyncFileServerImpl by serving the read end of
// a pipe, whose reads block until the pipe has data.
type testPipeReadServer struct {
	path string
	fd   int32
}

// Destroy implements AsyncFileServerImpl.Destroy.
func (s *testPipeReadServer) Destroy() {}

// OpenRead implements AsyncFileServerImpl.OpenRead.
func (s *testPipeReadServer) OpenRead(path string) (stateio.AsyncReader, error) {
	if path == s.path {
		return stateio.NewFDReader(s.fd, 4096, 2 /* maxRanges */, 1 /* maxParallel */), nil
	}
	return nil, fs.ErrNotExist
}

// OpenWrite implements AsyncFileServerImpl.OpenWrite.
func (s *testPipeReadServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	panic("unexpected call to OpenWrite")
}

// TestReadWaitOr checks that a client's WaitOr returns when its wake channel
// becomes readable while it waits for a read that the server's reader has not
// completed, and returns the read's completion later.
func TestReadWaitOr(t *testing.T) {
	const testPath = "pipe"
	var fds [2]int
	if err := unix.Pipe(fds[:]); err != nil {
		t.Fatalf("Pipe failed: %v", err)
	}
	defer unix.Close(fds[1])

	// The destination file.
	const dataLen = 8
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestReadWaitOr", 4096)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)

	// Set up the server, which takes ownership of the pipe's read end, and
	// the client.
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(&testPipeReadServer{path: testPath, fd: int32(fds[0])})
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	ar, err := client.OpenRead(testPath)
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer ar.Close()
	wr, ok := ar.(stateio.WaitOrAsyncReader)
	if !ok {
		t.Fatalf("client reader %T does not implement stateio.WaitOrAsyncReader", ar)
	}
	df, err := ar.RegisterDestinationFD(memfd, 4096, 0 /* discard */, nil)
	if err != nil {
		t.Fatalf("failed to register destination file: %v", err)
	}

	// A read at the current offset of the pipe (two ranges, since the server
	// submits single-range reads with pread(2), which pipes refuse).
	frs := []memmap.FileRange{{0, dataLen / 2}, {dataLen / 2, dataLen}}
	ar.AddReadv(0 /* id */, -1 /* off */, dataLen, df, frs, []unix.Iovec{
		{Base: &buf[0], Len: dataLen / 2},
		{Base: &buf[dataLen/2], Len: dataLen / 2},
	})
	wake := make(chan struct{}, 1)
	type result struct {
		cs  []stateio.Completion
		err error
	}
	results := make(chan result, 1)
	go func() {
		cs, err := wr.WaitOr(nil, wake)
		results <- result{cs, err}
	}()
	select {
	case r := <-results:
		t.Fatalf("WaitOr returned (%v, %v) before the read completed or a wake", r.cs, r.err)
	case <-time.After(100 * time.Millisecond):
	}
	wake <- struct{}{}
	select {
	case r := <-results:
		if r.err != nil || len(r.cs) != 0 {
			t.Fatalf("WaitOr woken returned (%v, %v), want no completions", r.cs, r.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("WaitOr did not return after a wake")
	}

	if _, err := unix.Write(fds[1], []byte("complete")); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	cs, err := wr.WaitOr(nil, wake)
	if err != nil || len(cs) != 1 || cs[0].ID != 0 || cs[0].N != dataLen || cs[0].Err != nil {
		t.Fatalf("WaitOr returned (%v, %v), want the completion of read 0 of %d bytes", cs, err, dataLen)
	}
	if string(buf[:dataLen]) != "complete" {
		t.Errorf("read %q, want %q", buf[:dataLen], "complete")
	}
}

func TestClientWatchdog(t *testing.T) {
	// Create random data.
	const testPath = "testfile"
	const chunkSize = 4096
	const dataLen = 2 * chunkSize
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	// Create the destination file.
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestClientWatchdog", dataLen)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)

	// Set up the server and client.
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(&testReadServer{
		path:         testPath,
		data:         data,
		maxReadBytes: chunkSize,
	})
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	// Open the file containing random data.
	ar, err := client.OpenRead(testPath)
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer ar.Close()

	// Read one chunk from the file.
	df, err := ar.RegisterDestinationFD(memfd, uint64(dataLen), 0 /* discard */, nil)
	if err != nil {
		t.Fatalf("failed to register destination file: %v", err)
	}
	ar.AddRead(0 /* id */, 0 /* off */, df, memmap.FileRange{0, chunkSize}, buf[:chunkSize])
	cs, err := ar.Wait(nil, 1 /* minCompletions */)
	if err != nil {
		t.Fatalf("AsyncReader.Wait before shutdown failed: %v", err)
	}
	if len(cs) != 1 {
		t.Fatalf("AsyncReader.Wait before shutdown returned %d completions, want 1", len(cs))
	}
	if c := cs[0]; c.ID != 0 || c.N != chunkSize || c.Err != nil {
		t.Errorf("AsyncReader.Wait before shutdown returned completion with ID=%d, N=%d, Err=%v, want ID=0, N=%d, Err=nil", c.ID, c.N, c.Err, chunkSize)
	}

	// Force connection shutdown and give the watchdog some time to respond.
	if err := serverSock.Shutdown(); err != nil {
		t.Fatalf("failed to shut down server socket: %v", err)
	}
	time.Sleep(time.Second)

	// Attempt to read the second chunk from the file and expect error.
	ar.AddRead(0 /* id */, chunkSize, df, memmap.FileRange{chunkSize, chunkSize * 2}, buf[chunkSize:chunkSize*2])
	cs, err = ar.Wait(cs[:0], 1 /* minCompletions */)
	if err == nil {
		t.Errorf("AsyncReader.Wait after shutdown got error nil, completions: %+v", cs)
	}
	t.Logf("AsyncReader.Wait after shutdown got error: %v", err)
}

// retryingReader is an AsyncReader that says it retries as its test sets.
type retryingReader struct {
	stateio.AsyncReader
	retrying *atomic.Bool
}

// Retrying implements stateio.RetryingAsyncReader.Retrying.
func (r retryingReader) Retrying() bool {
	return r.retrying.Load()
}

// testRetryingServer serves two files: "retrying", whose reader says whether
// it retries as retrying is set, and "plain", whose reader does not tell.
type testRetryingServer struct {
	retrying atomic.Bool
}

func (s *testRetryingServer) Destroy() {}

func (s *testRetryingServer) OpenRead(path string) (stateio.AsyncReader, error) {
	ar := stateio.NewIOReader(bytes.NewReader(make([]byte, 4096)), 4096, 1 /* maxRanges */, 1 /* maxParallel */)
	switch path {
	case "retrying":
		return retryingReader{ar, &s.retrying}, nil
	case "plain":
		return ar, nil
	}
	return nil, fs.ErrNotExist
}

func (s *testRetryingServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	panic("unexpected call to OpenWrite")
}

// TestReadRetrying checks that a client's reader says it retries as the
// server's reader of the file says, and not where the server's does not tell.
func TestReadRetrying(t *testing.T) {
	impl := &testRetryingServer{}
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(impl)
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	retryingOf := func(path string) stateio.RetryingAsyncReader {
		t.Helper()
		ar, err := client.OpenRead(path)
		if err != nil {
			t.Fatalf("failed to open remote file %q: %v", path, err)
		}
		t.Cleanup(func() { ar.Close() })
		r, ok := ar.(stateio.RetryingAsyncReader)
		if !ok {
			t.Fatalf("the client's reader, %T, does not say whether it retries", ar)
		}
		return r
	}
	r := retryingOf("retrying")
	if r.Retrying() {
		t.Errorf("Retrying while the server's reader does not: got true, want false")
	}
	impl.retrying.Store(true)
	if !r.Retrying() {
		t.Errorf("Retrying while the server's reader does: got false, want true")
	}
	impl.retrying.Store(false)
	if r.Retrying() {
		t.Errorf("Retrying once the server's reader no more does: got true, want false")
	}
	impl.retrying.Store(true)
	if retryingOf("plain").Retrying() {
		t.Errorf("Retrying of a file whose server's reader does not tell: got true, want false")
	}
}

// parallelReader is an AsyncReader that says it serves parallel reads at once.
type parallelReader struct {
	stateio.AsyncReader
	parallel int
}

// ParallelReads implements stateio.ParallelAsyncReader.ParallelReads.
func (r parallelReader) ParallelReads() int {
	return r.parallel
}

// testParallelServer serves files whose readers have 8 slots: "parallel",
// whose reader says it serves 6 reads at once, "excess", whose reader says 100,
// and "plain", whose reader does not tell.
type testParallelServer struct{}

func (s *testParallelServer) Destroy() {}

func (s *testParallelServer) OpenRead(path string) (stateio.AsyncReader, error) {
	ar := stateio.NewIOReader(bytes.NewReader(make([]byte, 4096)), 4096, 1 /* maxRanges */, 8 /* maxParallel */)
	switch path {
	case "parallel":
		return parallelReader{ar, 6}, nil
	case "excess":
		return parallelReader{ar, 100}, nil
	case "plain":
		return ar, nil
	}
	return nil, fs.ErrNotExist
}

func (s *testParallelServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	panic("unexpected call to OpenWrite")
}

// TestReadParallelReads checks that a client's reader says it serves as many
// reads at once as the server's reader of the file says, at most as many as
// it may have in flight, and none where the server's does not tell.
func TestReadParallelReads(t *testing.T) {
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(&testParallelServer{})
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	for _, tc := range []struct {
		path string
		want int
	}{
		{"parallel", 6},
		{"excess", 8},
		{"plain", 0},
	} {
		ar, err := client.OpenRead(tc.path)
		if err != nil {
			t.Fatalf("failed to open remote file %q: %v", tc.path, err)
		}
		r, ok := ar.(stateio.ParallelAsyncReader)
		if !ok {
			t.Fatalf("the client's reader, %T, does not say how many reads it serves at once", ar)
		}
		if got := r.ParallelReads(); got != tc.want {
			t.Errorf("ParallelReads of %q: got %d, want %d", tc.path, got, tc.want)
		}
		ar.Close()
	}
}

// kindReader is an AsyncReader that records the kind of each read it is
// given, as stateio.KindAsyncReader.SetReadKind says it.
type kindReader struct {
	stateio.AsyncReader
	next  map[int]stateio.ReadKind
	kinds []stateio.ReadKind
}

// SetReadKind implements stateio.KindAsyncReader.SetReadKind.
func (r *kindReader) SetReadKind(id int, kind stateio.ReadKind) {
	r.next[id] = kind
}

// AddRead implements stateio.AsyncReader.AddRead.
func (r *kindReader) AddRead(id int, off int64, dstFile stateio.DestinationFile, dstFR memmap.FileRange, dstMap []byte) {
	r.kinds = append(r.kinds, r.next[id])
	delete(r.next, id)
	r.AsyncReader.AddRead(id, off, dstFile, dstFR, dstMap)
}

// AddReadv implements stateio.AsyncReader.AddReadv.
func (r *kindReader) AddReadv(id int, off int64, total uint64, dstFile stateio.DestinationFile, dstFRs []memmap.FileRange, dstMaps []unix.Iovec) {
	r.kinds = append(r.kinds, r.next[id])
	delete(r.next, id)
	r.AsyncReader.AddReadv(id, off, total, dstFile, dstFRs, dstMaps)
}

// testKindServer serves a file whose reader records the kinds of its reads.
type testKindServer struct {
	reader *kindReader
}

func (s *testKindServer) Destroy() {}

func (s *testKindServer) OpenRead(path string) (stateio.AsyncReader, error) {
	s.reader = &kindReader{
		AsyncReader: stateio.NewIOReader(bytes.NewReader(make([]byte, 4*4096)), 4096, 2 /* maxRanges */, 4 /* maxParallel */),
		next:        make(map[int]stateio.ReadKind),
	}
	return s.reader, nil
}

func (s *testKindServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	panic("unexpected call to OpenWrite")
}

// TestReadKinds checks that the server's reader of a file is told the kind of
// each read of the client's reader, awaited or background, as the client's
// caller set it, and that a read whose kind was not set is of unknown kind.
func TestReadKinds(t *testing.T) {
	usrv := urpc.NewServer()
	srv := &testKindServer{}
	server, err := NewAsyncFileServer(srv)
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestReadKinds", 4*4096)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)
	ar, err := client.OpenRead("file")
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer ar.Close()
	kr, ok := ar.(stateio.KindAsyncReader)
	if !ok {
		t.Fatalf("the client's reader, %T, takes no read kinds", ar)
	}
	df, err := ar.RegisterDestinationFD(memfd, 4*4096, 0 /* discard */, nil)
	if err != nil {
		t.Fatalf("failed to register destination file: %v", err)
	}
	want := []stateio.ReadKind{stateio.ReadAwaited, stateio.ReadBackground, stateio.ReadUnknown, stateio.ReadBackground}
	for i, kind := range want {
		if kind != stateio.ReadUnknown {
			kr.SetReadKind(i, kind)
		}
		fr := memmap.FileRange{uint64(i) * 4096, uint64(i+1) * 4096}
		if i%2 == 0 {
			ar.AddRead(i, int64(fr.Start), df, fr, buf[fr.Start:fr.End])
		} else {
			ar.AddReadv(i, int64(fr.Start), 4096, df, []memmap.FileRange{fr}, []unix.Iovec{{Base: &buf[fr.Start], Len: 4096}})
		}
	}
	for done := 0; done < len(want); {
		cs, err := ar.Wait(nil, 1 /* minCompletions */)
		if err != nil {
			t.Fatalf("AsyncReader.Wait failed: %v", err)
		}
		done += len(cs)
	}
	if got := srv.reader.kinds; !slices.Equal(got, want) {
		t.Errorf("the server's reader was given reads of kinds %v, want %v", got, want)
	}
}

// testCacheServer is a testReadServer that keeps a cache, which says status.
type testCacheServer struct {
	testReadServer
	status CacheStatus
}

// CacheStatus implements CacheReporter.CacheStatus.
func (s *testCacheServer) CacheStatus() CacheStatus {
	return s.status
}

// TestCacheStatus checks that a client asking the server of its cache gets
// what the server's implementation says, or that there is none.
func TestCacheStatus(t *testing.T) {
	want := CacheStatus{Enabled: true, Complete: true, Files: 2, Referenced: 8192, Held: 8192, Filled: 4096}
	for _, tc := range []struct {
		name string
		impl AsyncFileServerImpl
		want CacheStatus
	}{
		{name: "cache", impl: &testCacheServer{status: want}, want: want},
		{name: "no cache", impl: &testReadServer{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usrv := urpc.NewServer()
			server, err := NewAsyncFileServer(tc.impl)
			if err != nil {
				t.Fatalf("failed to create AsyncFileServer: %v", err)
			}
			usrv.Register(server)
			clientSock, serverSock, err := unet.SocketPair(false /* packet */)
			if err != nil {
				t.Fatalf("failed to create socketpair: %v", err)
			}
			client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
			if err != nil {
				t.Fatalf("failed to create AsyncFileClient: %v", err)
			}
			defer client.DecRef()
			usrv.StartHandling(serverSock)
			got, err := client.CacheStatus()
			if err != nil || got != tc.want {
				t.Errorf("CacheStatus() = %+v, %v; want %+v, nil", got, err, tc.want)
			}
		})
	}
}

// cancelReaderAt is an io.ReaderAt whose reads say they began, then wait for
// canceled to be closed and fail.
type cancelReaderAt struct {
	began    chan struct{}
	canceled chan struct{}
}

// ReadAt implements io.ReaderAt.ReadAt.
func (r *cancelReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.began <- struct{}{}
	<-r.canceled
	return 0, unix.ECANCELED
}

// testCancelServer serves a file whose reads end only once the server's
// implementation is canceled.
type testCancelServer struct {
	src       cancelReaderAt
	destroyed bool
}

func (s *testCancelServer) Destroy() {
	s.destroyed = true
}

// Cancel implements Canceler.Cancel.
func (s *testCancelServer) Cancel() {
	close(s.src.canceled)
}

func (s *testCancelServer) OpenRead(path string) (stateio.AsyncReader, error) {
	return stateio.NewIOReader(&s.src, 4096, 1 /* maxRanges */, 1 /* maxParallel */), nil
}

func (s *testCancelServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	panic("unexpected call to OpenWrite")
}

// TestStopCancels checks that a server whose client goes while one of its
// reads waits, for something that only its implementation's Cancel ends,
// stops, as its implementation is canceled, then destroyed.
func TestStopCancels(t *testing.T) {
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestStopCancels", 4096)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)

	impl := &testCancelServer{src: cancelReaderAt{began: make(chan struct{}, 1), canceled: make(chan struct{})}}
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(impl)
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	// Serve as the checkpoint gofer does: until the client goes, then stop.
	stopped := make(chan struct{})
	go func() {
		usrv.Handle(serverSock)
		usrv.Stop(0)
		close(stopped)
	}()

	ar, err := client.OpenRead("file")
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer ar.Close()
	df, err := ar.RegisterDestinationFD(memfd, 4096, 0 /* discard */, nil)
	if err != nil {
		t.Fatalf("failed to register destination file: %v", err)
	}
	ar.AddRead(0 /* id */, 0 /* off */, df, memmap.FileRange{0, 4096}, buf)
	waited := make(chan error, 1)
	go func() {
		_, err := ar.Wait(nil, 1 /* minCompletions */)
		waited <- err
	}()
	<-impl.src.began

	// The client goes, as a sandbox that is killed does, its read in flight.
	if err := clientSock.Shutdown(); err != nil {
		t.Fatalf("failed to shut down client socket: %v", err)
	}
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatalf("the server did not stop within 10s of its client going while a read waited")
	}
	if !impl.destroyed {
		t.Errorf("the server stopped without destroying its implementation")
	}
	if err := <-waited; err == nil {
		t.Errorf("the client's Wait for the read in flight as it went returned nil, want an error")
	}
}

// timedReader is an AsyncReader whose completions say the times that a
// reader of an object store measures.
type timedReader struct {
	stateio.AsyncReader
	firstByte, transfer time.Duration
}

// Wait implements stateio.AsyncReader.Wait.
func (r timedReader) Wait(cs []stateio.Completion, minCompletions int) ([]stateio.Completion, error) {
	n := len(cs)
	cs, err := r.AsyncReader.Wait(cs, minCompletions)
	for i := n; i < len(cs); i++ {
		cs[i].FirstByte, cs[i].Transfer = r.firstByte, r.transfer
	}
	return cs, err
}

// testTimedServer serves a file whose reader says that each read took
// firstByte to its first byte and transfer to transfer its bytes.
type testTimedServer struct {
	firstByte, transfer time.Duration
}

func (s *testTimedServer) Destroy() {}

func (s *testTimedServer) OpenRead(path string) (stateio.AsyncReader, error) {
	ar := stateio.NewIOReader(bytes.NewReader(make([]byte, 4096)), 4096, 1 /* maxRanges */, 1 /* maxParallel */)
	return timedReader{ar, s.firstByte, s.transfer}, nil
}

func (s *testTimedServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	panic("unexpected call to OpenWrite")
}

// TestReadTimes checks that a client's completions say the times of the reads
// that the server's reader says, to the microsecond.
func TestReadTimes(t *testing.T) {
	memfd, buf, err := stateio.CreateMappedMemoryFD("stateipc.TestReadTimes", 4096)
	if err != nil {
		t.Fatalf("failed to create destination file: %v", err)
	}
	defer unix.Close(int(memfd))
	defer unix.Munmap(buf)
	impl := &testTimedServer{firstByte: 37*time.Millisecond + 412*time.Microsecond, transfer: 5 * time.Second}
	usrv := urpc.NewServer()
	server, err := NewAsyncFileServer(impl)
	if err != nil {
		t.Fatalf("failed to create AsyncFileServer: %v", err)
	}
	usrv.Register(server)
	clientSock, serverSock, err := unet.SocketPair(false /* packet */)
	if err != nil {
		t.Fatalf("failed to create socketpair: %v", err)
	}
	client, err := NewAsyncFileClient(urpc.NewClient(clientSock))
	if err != nil {
		t.Fatalf("failed to create AsyncFileClient: %v", err)
	}
	defer client.DecRef()
	usrv.StartHandling(serverSock)

	ar, err := client.OpenRead("timed")
	if err != nil {
		t.Fatalf("failed to open remote file: %v", err)
	}
	defer ar.Close()
	df, err := ar.RegisterDestinationFD(memfd, 4096, 0 /* discard */, nil)
	if err != nil {
		t.Fatalf("failed to register destination file: %v", err)
	}
	ar.AddRead(0 /* id */, 0 /* off */, df, memmap.FileRange{0, 4096}, buf)
	cs, err := ar.Wait(nil, 1 /* minCompletions */)
	if err != nil || len(cs) != 1 {
		t.Fatalf("AsyncReader.Wait = %v, %v; want one completion", cs, err)
	}
	if c := cs[0]; c.FirstByte != impl.firstByte || c.Transfer != impl.transfer {
		t.Errorf("completion says %v to the first byte and %v to transfer, want the server's %v and %v", c.FirstByte, c.Transfer, impl.firstByte, impl.transfer)
	}
}
