package sstable

import (
	"encoding/binary"
	"fmt"

	"github.com/golang/snappy"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/vlog"
)

// Binary block codec for SSTable v2.
//
// Block wire format (before compression):
//   [2B: entry_count]
//   For each entry:
//     [2B: shared_key_len][2B: unshared_key_len][unshared_key_bytes]
//     [1B: flags]  bit 0=tombstone, bit 1=has_vptr, bit 2=has_inline_value
//     [4B: value_crc]
//     [1B: hash_len][hash_bytes]
//     [8B: version.physical_ms][4B: version.logical]
//     [2B: writer_id_len][writer_id bytes]
//     if has_vptr: [8B: file_id][8B: offset][4B: size]   (20 bytes)
//     if has_inline_value: [4B: val_len][val bytes]
//
// On-disk block format:
//   [4B: compressed_size][4B: uncompressed_size][snappy_compressed_data]

const (
	flagTombstone = 1 << 0
	flagHasVPtr   = 1 << 1
	flagHasValue  = 1 << 2
)

// encodeBlock serializes a slice of TableEntry into binary and compresses with Snappy.
// Returns the on-disk bytes: [4B: compressed_size][4B: uncompressed_size][compressed_data]
func encodeBlock(entries []TableEntry) ([]byte, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("empty block")
	}

	raw := make([]byte, 0, len(entries)*128)
	raw = appendUint16(raw, uint16(len(entries)))

	var prevKey string
	for _, e := range entries {
		var err error
		raw, err = encodeTableEntry(raw, e, &prevKey)
		if err != nil {
			return nil, err
		}
	}

	compressed := snappy.Encode(nil, raw)

	result := make([]byte, 8+len(compressed))
	binary.BigEndian.PutUint32(result[0:4], uint32(len(compressed)))
	binary.BigEndian.PutUint32(result[4:8], uint32(len(raw)))
	copy(result[8:], compressed)

	return result, nil
}

func encodeTableEntry(raw []byte, e TableEntry, prevKey *string) ([]byte, error) {
	shared := 0
	minLen := len(*prevKey)
	if len(e.Key) < minLen {
		minLen = len(e.Key)
	}
	for shared < minLen && (*prevKey)[shared] == e.Key[shared] {
		shared++
	}
	unshared := len(e.Key) - shared

	raw = appendUint16(raw, uint16(shared))
	raw = appendUint16(raw, uint16(unshared))
	raw = append(raw, e.Key[shared:]...)

	*prevKey = e.Key

	var flags byte
	if e.Tombstone {
		flags |= flagTombstone
	}
	if e.VPtr != nil {
		flags |= flagHasVPtr
	}
	if len(e.Value) > 0 && e.VPtr == nil {
		flags |= flagHasValue
	}
	raw = append(raw, flags)

	raw = appendUint32(raw, e.ValueCRC)

	if len(e.ValueHash) > 255 {
		return nil, fmt.Errorf("value hash too long: %d", len(e.ValueHash))
	}
	raw = append(raw, byte(len(e.ValueHash)))
	raw = append(raw, e.ValueHash...)

	if e.Version != nil && e.Version.Hlc != nil {
		raw = appendUint64(raw, uint64(e.Version.Hlc.PhysicalMs))
		raw = appendUint32(raw, uint32(e.Version.Hlc.Logical))
	} else {
		raw = appendUint64(raw, 0)
		raw = appendUint32(raw, 0)
	}
	writerID := ""
	if e.Version != nil {
		writerID = e.Version.WriterId
	}
	raw = appendUint16(raw, uint16(len(writerID)))
	raw = append(raw, writerID...)

	if flags&flagHasVPtr != 0 {
		raw = appendUint64(raw, e.VPtr.FileID)
		raw = appendUint64(raw, e.VPtr.Offset)
		raw = appendUint32(raw, e.VPtr.Size)
	}

	if flags&flagHasValue != 0 {
		raw = appendUint32(raw, uint32(len(e.Value)))
		raw = append(raw, e.Value...)
	}

	return raw, nil
}

// decodeBlock decompresses and deserializes a binary block back into TableEntry slices.
// Input is: [4B: compressed_size][4B: uncompressed_size][compressed_data]
func decodeBlock(data []byte) ([]TableEntry, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("block too small: %d bytes", len(data))
	}

	compressedSize := binary.BigEndian.Uint32(data[0:4])

	if uint32(len(data)) < 8+compressedSize {
		return nil, fmt.Errorf("block truncated: have %d, need %d", len(data), 8+compressedSize)
	}

	raw, err := snappy.Decode(nil, data[8:8+compressedSize])
	if err != nil {
		return nil, fmt.Errorf("snappy decompress: %w", err)
	}

	if len(raw) < 2 {
		return nil, fmt.Errorf("decoded block too small")
	}

	entryCount := int(binary.BigEndian.Uint16(raw[0:2]))
	entries := make([]TableEntry, 0, entryCount)
	off := 2

	var prevKey []byte

	for i := 0; i < entryCount; i++ {
		e, err := decodeTableEntry(raw, &off, &prevKey, i)
		if err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}

	return entries, nil
}

func decodeTableEntry(raw []byte, off *int, prevKey *[]byte, i int) (TableEntry, error) {
	var e TableEntry

	if *off+4 > len(raw) {
		return e, fmt.Errorf("truncated at entry %d key_lens", i)
	}
	sharedLen := int(binary.BigEndian.Uint16(raw[*off : *off+2]))
	*off += 2
	unsharedLen := int(binary.BigEndian.Uint16(raw[*off : *off+2]))
	*off += 2

	if sharedLen > len(*prevKey) {
		return e, fmt.Errorf("invalid shared_len %d at entry %d", sharedLen, i)
	}
	if *off+unsharedLen > len(raw) {
		return e, fmt.Errorf("truncated at entry %d key", i)
	}

	keyBuf := make([]byte, sharedLen+unsharedLen)
	if sharedLen > 0 {
		copy(keyBuf, (*prevKey)[:sharedLen])
	}
	if unsharedLen > 0 {
		copy(keyBuf[sharedLen:], raw[*off:*off+unsharedLen])
	}
	*off += unsharedLen

	e.Key = string(keyBuf)
	*prevKey = keyBuf

	if *off >= len(raw) {
		return e, fmt.Errorf("truncated at entry %d flags", i)
	}
	flags := raw[*off]
	*off++
	e.Tombstone = flags&flagTombstone != 0

	if *off+4 > len(raw) {
		return e, fmt.Errorf("truncated at entry %d value_crc", i)
	}
	e.ValueCRC = binary.BigEndian.Uint32(raw[*off : *off+4])
	*off += 4

	if *off >= len(raw) {
		return e, fmt.Errorf("truncated at entry %d hash_len", i)
	}
	hashLen := int(raw[*off])
	*off++
	if hashLen > 0 {
		if *off+hashLen > len(raw) {
			return e, fmt.Errorf("truncated at entry %d hash", i)
		}
		e.ValueHash = make([]byte, hashLen)
		copy(e.ValueHash, raw[*off:*off+hashLen])
		*off += hashLen
	}

	if err := decodeTableEntryVersion(raw, off, i, &e); err != nil {
		return e, err
	}

	if err := decodeTableEntryPayload(raw, off, i, flags, &e); err != nil {
		return e, err
	}

	return e, nil
}

func decodeTableEntryVersion(raw []byte, off *int, i int, e *TableEntry) error {
	if *off+14 > len(raw) {
		return fmt.Errorf("truncated at entry %d version", i)
	}
	physMs := int64(binary.BigEndian.Uint64(raw[*off : *off+8]))
	*off += 8
	logical := int32(binary.BigEndian.Uint32(raw[*off : *off+4]))
	*off += 4
	writerLen := int(binary.BigEndian.Uint16(raw[*off : *off+2]))
	*off += 2
	writerID := ""
	if writerLen > 0 {
		if *off+writerLen > len(raw) {
			return fmt.Errorf("truncated at entry %d writer_id", i)
		}
		writerID = string(raw[*off : *off+writerLen])
		*off += writerLen
	}
	e.Version = &pb.Version{
		Hlc: &pb.HLC{
			PhysicalMs: physMs,
			Logical:    logical,
		},
		WriterId: writerID,
	}
	return nil
}

func decodeTableEntryPayload(raw []byte, off *int, i int, flags byte, e *TableEntry) error {
	if flags&flagHasVPtr != 0 {
		if *off+20 > len(raw) {
			return fmt.Errorf("truncated at entry %d vptr", i)
		}
		e.VPtr = &vlog.ValuePointer{
			FileID: binary.BigEndian.Uint64(raw[*off : *off+8]),
			Offset: binary.BigEndian.Uint64(raw[*off+8 : *off+16]),
			Size:   binary.BigEndian.Uint32(raw[*off+16 : *off+20]),
		}
		*off += 20
	}

	if flags&flagHasValue != 0 {
		if *off+4 > len(raw) {
			return fmt.Errorf("truncated at entry %d val_len", i)
		}
		valLen := int(binary.BigEndian.Uint32(raw[*off : *off+4]))
		*off += 4
		if *off+valLen > len(raw) {
			return fmt.Errorf("truncated at entry %d value", i)
		}
		e.Value = make([]byte, valLen)
		copy(e.Value, raw[*off:*off+valLen])
		*off += valLen
	}

	return nil
}

// encodeIndex serializes the sparse index into binary.
// Format: [4B: count] + N × [2B: key_len][key][8B: offset][4B: size]
func encodeIndex(index []IndexEntry) []byte {
	buf := make([]byte, 0, 4+len(index)*64)
	buf = appendUint32(buf, uint32(len(index)))
	for _, ie := range index {
		buf = appendUint16(buf, uint16(len(ie.Key)))
		buf = append(buf, ie.Key...)
		buf = appendUint64(buf, ie.Offset)
		buf = appendUint32(buf, ie.Size)
	}
	return buf
}

// decodeIndex deserializes a binary sparse index.
func decodeIndex(data []byte) ([]IndexEntry, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("index too small")
	}
	count := int(binary.BigEndian.Uint32(data[0:4]))
	index := make([]IndexEntry, 0, count)
	off := 4
	for i := 0; i < count; i++ {
		if off+2 > len(data) {
			return nil, fmt.Errorf("truncated index at entry %d", i)
		}
		keyLen := int(binary.BigEndian.Uint16(data[off : off+2]))
		off += 2
		if off+keyLen > len(data) {
			return nil, fmt.Errorf("truncated index key at entry %d", i)
		}
		key := string(data[off : off+keyLen])
		off += keyLen
		if off+12 > len(data) {
			return nil, fmt.Errorf("truncated index offset/size at entry %d", i)
		}
		offset := binary.BigEndian.Uint64(data[off : off+8])
		off += 8
		size := binary.BigEndian.Uint32(data[off : off+4])
		off += 4
		index = append(index, IndexEntry{Key: key, Offset: offset, Size: size})
	}
	return index, nil
}

// --- Helper functions ---

func appendUint16(buf []byte, v uint16) []byte {
	return append(buf, byte(v>>8), byte(v))
}

func appendUint32(buf []byte, v uint32) []byte {
	return append(buf, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

func appendUint64(buf []byte, v uint64) []byte {
	return append(buf, byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}
