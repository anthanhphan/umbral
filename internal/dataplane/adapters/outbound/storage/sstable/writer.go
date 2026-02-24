package sstable

import (
	"encoding/binary"
	"fmt"
	"os"

	"github.com/anthanhphan/umbral/internal/common/constants"
)

// Writer builds an SSTable file.
type Writer struct {
	f            *os.File
	path         string
	bloom        *BloomFilter
	index        []IndexEntry
	blockBuf     []TableEntry
	blockBufSize int // running estimate of blockBuf byte size
	blockSize    int
	offset       uint64
	count        uint64
	minKey       string
	maxKey       string
}

// NewWriter creates a new SSTable writer.
func NewWriter(path string, expectedKeys int) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create sstable: %w", err)
	}
	return &Writer{
		f:         f,
		path:      path,
		bloom:     NewBloomFilter(expectedKeys, 0.01),
		blockSize: constants.BlockSize,
	}, nil
}

// Add appends an entry to the SSTable. Entries MUST be added in sorted key order.
func (w *Writer) Add(entry TableEntry) error {
	w.bloom.Add([]byte(entry.Key))
	w.blockBuf = append(w.blockBuf, entry)
	w.blockBufSize += len(entry.Key) + len(entry.Value) + len(entry.ValueHash) + 80
	w.count++

	if w.minKey == "" || entry.Key < w.minKey {
		w.minKey = entry.Key
	}
	if entry.Key > w.maxKey {
		w.maxKey = entry.Key
	}

	// Flush when estimated size reaches block target
	if w.blockBufSize >= w.blockSize {
		if err := w.flushBlock(); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) flushBlock() error {
	if len(w.blockBuf) == 0 {
		return nil
	}

	data, err := encodeBlock(w.blockBuf)
	if err != nil {
		return fmt.Errorf("encode block: %w", err)
	}

	// Write block (encodeBlock already includes the header)
	if _, err := w.f.Write(data); err != nil {
		return err
	}

	// Record index entry for this block (first key)
	w.index = append(w.index, IndexEntry{
		Key:    w.blockBuf[0].Key,
		Offset: w.offset,
		Size:   uint32(len(data)),
	})

	w.offset += uint64(len(data))
	w.blockBuf = w.blockBuf[:0]
	w.blockBufSize = 0
	return nil
}

// Finish completes the SSTable, writing the index, bloom filter, and footer.
// Returns metadata about the table.
func (w *Writer) Finish() (*TableMeta, error) {
	// Flush remaining entries
	if err := w.flushBlock(); err != nil {
		return nil, err
	}

	// Write index block (binary encoded)
	indexOffset := w.offset
	indexData := encodeIndex(w.index)
	indexHeader := make([]byte, 4)
	binary.BigEndian.PutUint32(indexHeader, uint32(len(indexData)))
	if _, err := w.f.Write(indexHeader); err != nil {
		return nil, err
	}
	if _, err := w.f.Write(indexData); err != nil {
		return nil, err
	}
	indexSize := uint32(4 + len(indexData))
	w.offset += uint64(indexSize)

	// Write bloom filter
	bloomOffset := w.offset
	bloomData := w.bloom.MarshalBinary()
	bloomHeader := make([]byte, 4)
	binary.BigEndian.PutUint32(bloomHeader, uint32(len(bloomData)))
	if _, err := w.f.Write(bloomHeader); err != nil {
		return nil, err
	}
	if _, err := w.f.Write(bloomData); err != nil {
		return nil, err
	}
	bloomSize := uint32(4 + len(bloomData))
	w.offset += uint64(bloomSize)

	// Write footer (fixed 48 bytes) — v2 binary format
	footer := Footer{
		IndexOffset: indexOffset,
		IndexSize:   indexSize,
		BloomOffset: bloomOffset,
		BloomSize:   bloomSize,
		EntryCount:  w.count,
		Magic:       constants.MagicV2,
	}
	footerBuf := make([]byte, constants.FooterSize)
	binary.BigEndian.PutUint64(footerBuf[0:8], footer.IndexOffset)
	binary.BigEndian.PutUint32(footerBuf[8:12], footer.IndexSize)
	binary.BigEndian.PutUint64(footerBuf[12:20], footer.BloomOffset)
	binary.BigEndian.PutUint32(footerBuf[20:24], footer.BloomSize)
	binary.BigEndian.PutUint64(footerBuf[24:32], footer.EntryCount)
	binary.BigEndian.PutUint64(footerBuf[32:40], footer.Magic)
	// 8 bytes reserved
	if _, err := w.f.Write(footerBuf); err != nil {
		return nil, err
	}

	if err := w.f.Sync(); err != nil {
		return nil, err
	}

	info, _ := w.f.Stat()
	fileSize := info.Size()

	if err := w.f.Close(); err != nil {
		return nil, err
	}

	return &TableMeta{
		Path:       w.path,
		MinKey:     w.minKey,
		MaxKey:     w.maxKey,
		NumEntries: w.count,
		FileSize:   fileSize,
	}, nil
}
