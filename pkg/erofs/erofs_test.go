// Copyright 2023 The gVisor Authors.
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

package erofs

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"testing"

	"gvisor.dev/gvisor/pkg/errors/linuxerr"
	"gvisor.dev/gvisor/pkg/hostarch"
)

func TestOnDiskStructureSizes(t *testing.T) {
	if sb := new(SuperBlock); sb.SizeBytes() != SuperBlockSize {
		t.Errorf("wrong superblock size: want %d, got %d", SuperBlockSize, sb.SizeBytes())
	}

	if i := new(InodeCompact); i.SizeBytes() != InodeCompactSize {
		t.Errorf("wrong compact inode size: want %d, got %d", InodeCompactSize, i.SizeBytes())
	}

	if i := new(InodeExtended); i.SizeBytes() != InodeExtendedSize {
		t.Errorf("wrong extended inode size: want %d, got %d", InodeExtendedSize, i.SizeBytes())
	}

	if d := new(Dirent); d.SizeBytes() != DirentSize {
		t.Errorf("wrong dirent size: want %d, got %d", DirentSize, d.SizeBytes())
	}

	if c := new(ChunkIndex); c.SizeBytes() != ChunkIndexSize {
		t.Errorf("wrong chunk index size: want %d, got %d", ChunkIndexSize, c.SizeBytes())
	}

	if d := new(DeviceSlot); d.SizeBytes() != DeviceSlotSize {
		t.Errorf("wrong device slot size: want %d, got %d", DeviceSlotSize, d.SizeBytes())
	}
}

// TestInlineInodeStraddlingBlockBoundary checks that a FlatInline inode whose
// extended inode straddles a block boundary (its inline tail begins in the next
// block) is accepted, not rejected with EUCLEAN. erofs-utils >= 1.9 emits this
// layout and the Linux kernel reads it.
func TestInlineInodeStraddlingBlockBoundary(t *testing.T) {
	const (
		blockSize = 4096
		nid       = 127  // off = nid<<InodeSlotBits = 4064: 32 bytes before block end
		size      = 4050 // tail 4050 > blockSize-InodeExtendedSize (4032), but valid
	)

	img := make([]byte, 3*blockSize)

	sb := SuperBlock{
		Magic:         SuperBlockMagicV1,
		BlockSizeBits: 12, // 4096
		RootNid:       nid,
		Blocks:        3,
	}
	sb.MarshalUnsafe(img[SuperBlockOffset:])

	off := nid << InodeSlotBits
	ino := InodeExtended{
		Format: uint16(InodeLayoutExtended<<InodeLayoutBit | InodeDataLayoutFlatInline<<InodeDataLayoutBit),
		Mode:   0x81a4, // S_IFREG | 0o644
		Size:   size,
		Nlink:  1,
	}
	ino.MarshalUnsafe(img[off:])

	idataOff := off + InodeExtendedSize
	want := make([]byte, size)
	for i := range want {
		want[i] = byte(i % 251)
	}
	copy(img[idataOff:], want)

	f, err := os.CreateTemp(t.TempDir(), "erofs")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	if _, err := f.Write(img); err != nil {
		t.Fatalf("Write: %v", err)
	}
	image, err := OpenImage(f) // takes ownership of f
	if err != nil {
		t.Fatalf("OpenImage: %v", err)
	}
	defer image.Close()

	inode, err := image.Inode(nid)
	if err != nil {
		t.Fatalf("Inode(%d): %v", nid, err)
	}
	got, err := image.BytesAt(inode.idataOff, inode.size)
	if err != nil {
		t.Fatalf("BytesAt: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("inline data mismatch: got %d bytes, want %d", len(got), len(want))
	}
}

// chunkImageData returns a 16-block image whose root inode is a chunk-based
// regular file of the given size, with a chunk map of the given format that
// holds idxs. A block map holds only their block addresses.
func chunkImageData(format uint16, extended bool, size uint64, idxs []ChunkIndex) []byte {
	data := make([]byte, 16*hostarch.PageSize)
	sb := SuperBlock{Magic: SuperBlockMagicV1, BlockSizeBits: uint8(hostarch.PageShift), RootNid: 127, Blocks: 16, FeatureIncompat: FeatureIncompatChunkedFile}
	sb.MarshalUnsafe(data[SuperBlockOffset:])
	off := int(sb.RootNid) << InodeSlotBits
	if extended {
		ino := InodeExtended{Format: InodeLayoutExtended | InodeDataLayoutChunkBased<<InodeDataLayoutBit, Mode: 0x81a4, Size: size, Nlink: 1, RawBlockAddr: uint32(format)}
		ino.MarshalUnsafe(data[off:])
		off += InodeExtendedSize
	} else {
		ino := InodeCompact{Format: InodeDataLayoutChunkBased << InodeDataLayoutBit, Mode: 0x81a4, Size: uint32(size), Nlink: 1, RawBlockAddr: uint32(format)}
		ino.MarshalUnsafe(data[off:])
		off += InodeCompactSize
	}
	if format&ChunkFormatIndexes != 0 {
		off = (off + ChunkIndexSize - 1) &^ (ChunkIndexSize - 1)
		for _, idx := range idxs {
			idx.MarshalUnsafe(data[off:])
			off += ChunkIndexSize
		}
	} else {
		for _, idx := range idxs {
			binary.LittleEndian.PutUint32(data[off:], idx.StartBlkLo)
			off += BlockMapEntrySize
		}
	}
	return data
}

// chunkImage returns an image from chunkImageData that maps each chunk to the
// corresponding entry of blocks.
func chunkImage(t *testing.T, format uint16, extended bool, size uint64, blocks []uint32) *Image {
	t.Helper()
	var idxs []ChunkIndex
	for _, block := range blocks {
		idxs = append(idxs, ChunkIndex{DeviceID: 0xffff, StartBlkHi: 0xffff, StartBlkLo: block})
	}
	// OpenImage takes ownership of the file.
	image, err := OpenImage(tempFile(t, chunkImageData(format, extended, size, idxs)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(image.Close)
	return image
}

func TestMapChunks(t *testing.T) {
	for _, indexes := range []uint16{0, ChunkFormatIndexes} {
		for _, extended := range []bool{false, true} {
			for _, bits := range []uint16{0, 1, 2} {
				name := fmt.Sprintf("indexes=%t/extended=%t/bits=%d", indexes != 0, extended, bits)
				t.Run(name, func(t *testing.T) {
					page := uint64(hostarch.PageSize)
					chunk := page << bits
					blocksPerChunk := uint32(1) << bits
					size := 5*chunk + 17
					image := chunkImage(t, indexes|bits, extended, size, []uint32{4, 4 + blocksPerChunk, NullAddr, NullAddr, 12, 4})
					inode, err := image.Inode(image.RootNid())
					if err != nil {
						t.Fatal(err)
					}
					if got := image.TotalBlocks(); got != 16 {
						t.Errorf("TotalBlocks() = %d, want 16", got)
					}
					first := Extent{Off: 0, Length: 2 * chunk, ImageOff: 4 * page, Mapped: true}
					second := Extent{Off: chunk, Length: chunk, ImageOff: (4 + uint64(blocksPerChunk)) * page, Mapped: true}
					hole := Extent{Off: 2 * chunk, Length: 2 * chunk}
					lastHole := Extent{Off: 3 * chunk, Length: chunk}
					fifth := Extent{Off: 4 * chunk, Length: chunk, ImageOff: 12 * page, Mapped: true}
					tail := Extent{Off: 5 * chunk, Length: page, ImageOff: 4 * page, Mapped: true}
					for _, tc := range []struct {
						off  uint64
						want Extent
					}{
						{0, first},
						{chunk - 1, first},
						{chunk, second},
						{2*chunk - 1, second},
						{2 * chunk, hole},
						{3*chunk + 13, lastHole},
						{4 * chunk, fifth},
						{5*chunk - 1, fifth},
						{5 * chunk, tail},
						{size - 1, tail},
					} {
						got, err := inode.MapBlocks(tc.off)
						if err != nil {
							t.Fatalf("MapBlocks(%d): %v", tc.off, err)
						}
						if got != tc.want {
							t.Errorf("MapBlocks(%d) = %+v, want %+v", tc.off, got, tc.want)
						}
					}
				})
			}
		}
	}
}

// TestHoleAfterLastBlock checks that a hole doesn't merge into a chunk that
// ends just before block NullAddr.
func TestHoleAfterLastBlock(t *testing.T) {
	page := uint64(hostarch.PageSize)
	image := chunkImage(t, ChunkFormatIndexes, false, 2*page, []uint32{NullAddr - 1, NullAddr})
	inode, err := image.Inode(image.RootNid())
	if err != nil {
		t.Fatal(err)
	}
	// MapBlocks would fail the range check, so check the merge itself.
	got, err := inode.mapChunks(0)
	if err != nil {
		t.Fatalf("mapChunks(0): %v", err)
	}
	if want := (Extent{Off: 0, Length: page, ImageOff: uint64(NullAddr-1) * page, Mapped: true}); got != want {
		t.Errorf("mapChunks(0) = %+v, want %+v", got, want)
	}
}

func TestInvalidChunks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		format   uint16
		size     uint64
		blocks   []uint32
		off      uint64
		inodeErr error
		mapErr   error
	}{
		{name: "48-bit addresses", format: 0x40, size: uint64(hostarch.PageSize), inodeErr: linuxerr.ENOTSUP},
		{name: "oversized file", size: math.MaxUint64, inodeErr: linuxerr.EUCLEAN},
		{name: "truncated map", size: math.MaxInt64, off: math.MaxInt64 - 1, mapErr: linuxerr.EUCLEAN},
		{name: "past image", size: uint64(hostarch.PageSize), blocks: []uint32{16}, mapErr: linuxerr.EUCLEAN},
		{name: "truncated data", format: 1, size: 2 * uint64(hostarch.PageSize), blocks: []uint32{15}, mapErr: linuxerr.EUCLEAN},
		{name: "large chunk", format: 31, size: uint64(hostarch.PageSize), blocks: []uint32{4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			image := chunkImage(t, tc.format, true, tc.size, tc.blocks)
			inode, err := image.Inode(image.RootNid())
			if err != tc.inodeErr {
				t.Fatalf("Inode: %v, want %v", err, tc.inodeErr)
			}
			if err != nil {
				return
			}
			if _, err := inode.MapBlocks(tc.off); err != tc.mapErr {
				t.Errorf("MapBlocks(%d): %v, want %v", tc.off, err, tc.mapErr)
			}
		})
	}
}

// TestBlockSizeBits checks that only block sizes from the host page size up to
// 64 KiB are accepted, and that a bad size is rejected before the superblock
// checksum is read.
func TestBlockSizeBits(t *testing.T) {
	open := func(bits uint8, compat uint32) error {
		img := make([]byte, hostarch.PageSize)
		sb := SuperBlock{Magic: SuperBlockMagicV1, BlockSizeBits: bits, Blocks: 1, FeatureCompat: compat}
		sb.MarshalUnsafe(img[SuperBlockOffset:])
		f, err := os.CreateTemp(t.TempDir(), "erofs")
		if err != nil {
			t.Fatalf("CreateTemp: %v", err)
		}
		if _, err := f.Write(img); err != nil {
			t.Fatalf("Write: %v", err)
		}
		// OpenImage takes ownership of f on success.
		image, err := OpenImage(f)
		if err != nil {
			f.Close()
			return err
		}
		image.Close()
		return nil
	}
	for bits := uint8(hostarch.PageShift); bits <= maxBlockSizeBits; bits++ {
		if err := open(bits, 0); err != nil {
			t.Errorf("OpenImage with BlockSizeBits=%d: %v", bits, err)
		}
	}
	for _, bits := range []uint8{uint8(hostarch.PageShift) - 1, maxBlockSizeBits + 1, 32, 40} {
		for _, compat := range []uint32{0, FeatureCompatSuperBlockChecksum} {
			if err := open(bits, compat); err == nil {
				t.Errorf("OpenImage with BlockSizeBits=%d and FeatureCompat=%#x succeeded", bits, compat)
			}
		}
	}
}

// deviceTableImageData returns an image from chunkImageData with a device
// table of n extra devices of 4 blocks each, which follow the image's 16 blocks
// in the image file at their unified addresses: blocks [16, 20), [20, 24), and
// so on.
func deviceTableImageData(n, format uint16, size uint64, idxs []ChunkIndex) []byte {
	page := int(hostarch.PageSize)
	data := chunkImageData(format, false, size, idxs)
	var sb SuperBlock
	sb.UnmarshalUnsafe(data[SuperBlockOffset:])
	sb.FeatureIncompat |= FeatureIncompatDeviceTable
	sb.ExtraDevices = n
	sb.DevTableSlotOff = uint16(2 * page / DeviceSlotSize)
	sb.MarshalUnsafe(data[SuperBlockOffset:])
	for k := range int(n) {
		slot := DeviceSlot{BlocksLo: 4, UniAddrLo: 16 + uint32(k)*4}
		slot.MarshalUnsafe(data[2*page+k*DeviceSlotSize:])
	}
	return append(data, make([]byte, int(n)*4*page)...)
}

// TestDeviceTableFeatureClear checks that the device table is ignored without
// its feature bit.
func TestDeviceTableFeatureClear(t *testing.T) {
	page := uint64(hostarch.PageSize)
	data := deviceTableImageData(1, ChunkFormatIndexes, page, []ChunkIndex{{DeviceID: 1, StartBlkLo: 2}})
	var sb SuperBlock
	sb.UnmarshalUnsafe(data[SuperBlockOffset:])
	sb.FeatureIncompat &^= FeatureIncompatDeviceTable
	sb.MarshalUnsafe(data[SuperBlockOffset:])
	image, err := OpenImage(tempFile(t, data))
	if err != nil {
		t.Fatal(err)
	}
	defer image.Close()
	if got := image.TotalBlocks(); got != 16 {
		t.Errorf("TotalBlocks() = %d, want 16", got)
	}
	inode, err := image.Inode(image.RootNid())
	if err != nil {
		t.Fatal(err)
	}
	got, err := inode.MapBlocks(0)
	if err != nil {
		t.Fatalf("MapBlocks(0): %v", err)
	}
	if want := (Extent{Off: 0, Length: page, ImageOff: 2 * page, Mapped: true}); got != want {
		t.Errorf("MapBlocks(0) = %+v, want %+v", got, want)
	}
}

// tempFile returns a file that holds data.
func tempFile(t testing.TB, data []byte) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "erofs")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		t.Fatal(err)
	}
	return f
}

// TestDeviceTable checks which images with a device table open, and how their
// chunks map to the image file.
func TestDeviceTable(t *testing.T) {
	page := uint64(hostarch.PageSize)
	for _, tc := range []struct {
		name    string
		devices uint16
		format  uint16
		size    uint64
		idxs    []ChunkIndex
		// slot, if set, replaces the first device's slot.
		slot *DeviceSlot
		// slotOff, if set, replaces the device table's slot offset.
		slotOff uint16
		refused bool
		want    []Extent
		mapErr  error
	}{
		{
			// Blocks 0 and 1 are consecutive, but on different devices.
			name:    "no merge across devices",
			devices: 2,
			format:  ChunkFormatIndexes,
			size:    2 * page,
			idxs:    []ChunkIndex{{DeviceID: 1, StartBlkLo: 0}, {DeviceID: 2, StartBlkLo: 1}},
			want: []Extent{
				{Off: 0, Length: page, ImageOff: 16 * page, Mapped: true},
				{Off: page, Length: page, ImageOff: 21 * page, Mapped: true},
			},
		},
		{
			// A chunk on device 0 names a unified address, here in device 1's
			// range. Device ID 4 is masked to 0, so the chunks merge.
			name:    "device 0 names a unified address",
			devices: 2,
			format:  ChunkFormatIndexes,
			size:    2 * page,
			idxs:    []ChunkIndex{{DeviceID: 0, StartBlkLo: 17}, {DeviceID: 4, StartBlkLo: 18}},
			want:    []Extent{{Off: 0, Length: 2 * page, ImageOff: 17 * page, Mapped: true}},
		},
		{
			// A block map holds no device IDs, so it names unified addresses.
			name:    "block map",
			devices: 1,
			format:  0,
			size:    page,
			idxs:    []ChunkIndex{{StartBlkLo: 17}},
			want:    []Extent{{Off: 0, Length: page, ImageOff: 17 * page, Mapped: true}},
		},
		{
			// Device IDs are masked to the bits that hold the device count,
			// so 2 and 6 both name device 2. Holes merge whatever their
			// device IDs, even an unknown one.
			name:    "masked device IDs",
			devices: 2,
			format:  ChunkFormatIndexes,
			size:    4 * page,
			idxs:    []ChunkIndex{{DeviceID: 2, StartBlkLo: 0}, {DeviceID: 6, StartBlkLo: 1}, {DeviceID: 1, StartBlkLo: NullAddr}, {DeviceID: 3, StartBlkLo: NullAddr}},
			want: []Extent{
				{Off: 0, Length: 2 * page, ImageOff: 20 * page, Mapped: true},
				{Off: 2 * page, Length: 2 * page},
			},
		},
		{
			// With 3 devices, the mask keeps 2 bits, so 7 names device 3.
			name:    "mask of 3 devices",
			devices: 3,
			format:  ChunkFormatIndexes,
			size:    page,
			idxs:    []ChunkIndex{{DeviceID: 7, StartBlkLo: 1}},
			want:    []Extent{{Off: 0, Length: page, ImageOff: 25 * page, Mapped: true}},
		},
		{
			name:    "unknown device",
			devices: 4,
			format:  ChunkFormatIndexes,
			size:    page,
			idxs:    []ChunkIndex{{DeviceID: 5, StartBlkLo: 1}},
			mapErr:  linuxerr.EIO,
		},
		{
			name:    "run to its device's end",
			devices: 2,
			format:  ChunkFormatIndexes,
			size:    2 * page,
			idxs:    []ChunkIndex{{DeviceID: 1, StartBlkLo: 2}, {DeviceID: 1, StartBlkLo: 3}},
			want:    []Extent{{Off: 0, Length: 2 * page, ImageOff: 18 * page, Mapped: true}},
		},
		{
			// The file ends inside the two-block chunk, so only the chunk's
			// first block, device 1's last, is read.
			name:    "partial chunk at its device's end",
			devices: 2,
			format:  ChunkFormatIndexes | 1,
			size:    page,
			idxs:    []ChunkIndex{{DeviceID: 1, StartBlkLo: 3}},
			want:    []Extent{{Off: 0, Length: page, ImageOff: 19 * page, Mapped: true}},
		},
		{
			// The two-block chunk starts at device 1's last block, so its
			// second block is in device 2's unified range.
			name:    "chunk past its device",
			devices: 2,
			format:  ChunkFormatIndexes | 1,
			size:    2 * page,
			idxs:    []ChunkIndex{{DeviceID: 1, StartBlkLo: 3}},
			mapErr:  linuxerr.EIO,
		},
		{
			name:    "device table past image file",
			devices: 1,
			slotOff: uint16(32 * page / DeviceSlotSize),
			refused: true,
		},
		{
			name:    "no unified address",
			devices: 1,
			slot:    &DeviceSlot{BlocksLo: 4},
			refused: true,
		},
		{
			name:    "device past image file",
			devices: 1,
			slot:    &DeviceSlot{BlocksLo: 5, UniAddrLo: 16},
			refused: true,
		},
		{
			name:    "device end past 2^32 blocks",
			devices: 1,
			slot:    &DeviceSlot{BlocksLo: 2, UniAddrLo: math.MaxUint32},
			refused: true,
		},
		{
			// erofs-utils 1.4's mkfs.erofs --blobdev writes this slot, and
			// the chunk's data is in another file.
			name:    "chunk on a device without blocks",
			devices: 1,
			format:  ChunkFormatIndexes,
			size:    page,
			idxs:    []ChunkIndex{{DeviceID: 1, StartBlkLo: 0}},
			slot:    &DeviceSlot{},
			mapErr:  linuxerr.EIO,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := deviceTableImageData(tc.devices, tc.format, tc.size, tc.idxs)
			if tc.slot != nil {
				tc.slot.MarshalUnsafe(data[2*page:])
			}
			if tc.slotOff != 0 {
				var sb SuperBlock
				sb.UnmarshalUnsafe(data[SuperBlockOffset:])
				sb.DevTableSlotOff = tc.slotOff
				sb.MarshalUnsafe(data[SuperBlockOffset:])
			}
			f := tempFile(t, data)
			image, err := OpenImage(f)
			if (err != nil) != tc.refused {
				t.Fatalf("OpenImage: %v, want refused %t", err, tc.refused)
			}
			if err != nil {
				f.Close()
				return
			}
			defer image.Close()
			wantBlocks := 16 + 4*uint64(tc.devices)
			if tc.slot != nil {
				wantBlocks = wantBlocks - 4 + uint64(tc.slot.BlocksLo)
			}
			if got, want := image.TotalBlocks(), wantBlocks; got != want {
				t.Errorf("TotalBlocks() = %d, want %d", got, want)
			}
			inode, err := image.Inode(image.RootNid())
			if err != nil {
				t.Fatal(err)
			}
			if tc.mapErr != nil {
				if _, err := inode.MapBlocks(0); err != tc.mapErr {
					t.Errorf("MapBlocks(0): %v, want %v", err, tc.mapErr)
				}
				return
			}
			for _, want := range tc.want {
				got, err := inode.MapBlocks(want.Off)
				if err != nil {
					t.Fatalf("MapBlocks(%d): %v", want.Off, err)
				}
				if got != want {
					t.Errorf("MapBlocks(%d) = %+v, want %+v", want.Off, got, want)
				}
			}
		})
	}
}
