// Package sstable implements sorted string tables for the LSM tree.
// An SSTable is an immutable, sorted on-disk file with data blocks,
// a sparse index, a bloom filter, and binary encoding with Snappy compression.
//
// File layout:
//
//	[data block 0][data block 1]...[data block N]
//	[index block][bloom filter block][footer (48 bytes)]
//
// Files are organized into:
//   - sstable.go  — shared types, constants
//   - writer.go   — SSTable construction (Writer)
//   - reader.go   — SSTable reading (Reader)
//   - iterator.go — iteration (TableIterator, MergeIterator, MemtableIteratorAdapter)
//   - block_codec.go — binary block encoding/decoding with Snappy compression
//   - block_cache.go — sharded LRU block cache
//   - bloom.go    — Bloom filter
package sstable

import (
	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/vlog"
)

// TableEntry represents a single entry in the SSTable.
// For large values, Value is nil and VPtr holds the vlog pointer.
// For small values (inline), Value is set and VPtr is zero.
type TableEntry struct {
	Key       string             `json:"k"`
	Version   *pb.Version        `json:"v,omitempty"`
	ValueHash []byte             `json:"vh,omitempty"`
	ValueCRC  uint32             `json:"vc,omitempty"`
	Tombstone bool               `json:"t,omitempty"`
	Value     []byte             `json:"val,omitempty"` // inline small values
	VPtr      *vlog.ValuePointer `json:"vp,omitempty"`  // pointer to vlog for large values
}

// IndexEntry maps a key to the offset/size of a data block.
type IndexEntry struct {
	Key    string `json:"k"`
	Offset uint64 `json:"o"`
	Size   uint32 `json:"s"`
}

// Footer is written at the end of an SSTable file.
type Footer struct {
	IndexOffset uint64
	IndexSize   uint32
	BloomOffset uint64
	BloomSize   uint32
	EntryCount  uint64
	Magic       uint64
}

// TableMeta holds metadata about an SSTable for the manifest.
type TableMeta struct {
	ID         uint64
	Level      int
	Path       string
	MinKey     string
	MaxKey     string
	NumEntries uint64
	FileSize   int64
}
