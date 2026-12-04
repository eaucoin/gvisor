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

package s3test

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"testing"

	"github.com/pierrec/lz4/v4"
)

// Seekable returns data as a seekable file of LZ4 blocks, as a store may keep
// a pages file compressed: blocks that each hold frameBytes of data, the last
// fewer, then the seek table of zstd's seekable format (zstd's
// contrib/seekable_format), with each block's CRC-32 (IEEE); and the size of
// the seek table, its skippable frame whole.
func Seekable(t testing.TB, data []byte, frameBytes int) ([]byte, int64) {
	t.Helper()
	var chunks [][]byte
	for off := 0; off < len(data); off += frameBytes {
		chunks = append(chunks, data[off:min(off+frameBytes, len(data))])
	}
	return SeekableOf(t, chunks)
}

// SeekableOf returns chunks as the blocks of a seekable file, as Seekable
// does, a block each, whatever their sizes.
func SeekableOf(t testing.TB, chunks [][]byte) ([]byte, int64) {
	t.Helper()
	var file, entries []byte
	for _, chunk := range chunks {
		block := make([]byte, lz4.CompressBlockBound(len(chunk)))
		n, err := lz4.CompressBlock(chunk, block, nil)
		if err != nil {
			t.Fatalf("lz4.CompressBlock: %v", err)
		}
		file = append(file, block[:n]...)
		entries = binary.LittleEndian.AppendUint32(entries, uint32(n))
		entries = binary.LittleEndian.AppendUint32(entries, uint32(len(chunk)))
		entries = binary.LittleEndian.AppendUint32(entries, crc32.ChecksumIEEE(chunk))
	}
	const footerBytes = 9
	table := binary.LittleEndian.AppendUint32(nil, 0x184D2A5E)
	table = binary.LittleEndian.AppendUint32(table, uint32(len(entries)+footerBytes))
	table = append(table, entries...)
	table = binary.LittleEndian.AppendUint32(table, uint32(len(chunks)))
	// The descriptor: each entry holds its block's checksum.
	table = append(table, 0x80)
	table = binary.LittleEndian.AppendUint32(table, 0x8F92EAB1)
	return append(file, table...), int64(len(table))
}

// SeekTableSHA256 returns the SHA-256, in lowercase hex, of the seek table of
// file, a seekable file whose seek table takes tableBytes, as its options give
// it to a FileServer.
func SeekTableSHA256(file []byte, tableBytes int64) string {
	sum := sha256.Sum256(file[int64(len(file))-tableBytes:])
	return hex.EncodeToString(sum[:])
}
