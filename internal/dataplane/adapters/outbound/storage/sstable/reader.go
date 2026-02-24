package sstable

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"sort"

	"github.com/anthanhphan/umbral/internal/common/constants"
)

// Reader provides random-access reads to an SSTable file.
type Reader struct {
	f      *os.File
	path   string
	footer Footer
	index  []IndexEntry
	bloom  *BloomFilter
	meta   *TableMeta
	cache  *BlockCache // optional shared block cache
}

// OpenReader opens an SSTable for reading.
func OpenReader(path string) (*Reader, error) {
	return OpenReaderWithCache(path, nil)
}

// OpenReaderWithCache opens an SSTable with an optional shared block cache.
func OpenReaderWithCache(path string, cache *BlockCache) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open sstable: %w", err)
	}

	r := &Reader{f: f, path: path, cache: cache}

	if err := r.readFooter(); err != nil {
		_ = f.Close()
		return nil, err
	}

	if err := r.readIndex(); err != nil {
		_ = f.Close()
		return nil, err
	}

	if err := r.readBloom(); err != nil {
		_ = f.Close()
		return nil, err
	}

	// Extract min/max from index
	minKey := ""
	maxKey := ""
	if len(r.index) > 0 {
		minKey = r.index[0].Key
		maxKey = r.index[len(r.index)-1].Key
	}

	r.meta = &TableMeta{
		Path:       path,
		MinKey:     minKey,
		MaxKey:     maxKey,
		NumEntries: r.footer.EntryCount,
	}

	return r, nil
}

func (r *Reader) readFooter() error {
	info, err := r.f.Stat()
	if err != nil {
		return err
	}
	if info.Size() < constants.FooterSize {
		return fmt.Errorf("sstable too small: %d bytes", info.Size())
	}

	buf := make([]byte, constants.FooterSize)
	if _, err := r.f.ReadAt(buf, info.Size()-int64(constants.FooterSize)); err != nil {
		return fmt.Errorf("read footer: %w", err)
	}

	r.footer = Footer{
		IndexOffset: binary.BigEndian.Uint64(buf[0:8]),
		IndexSize:   binary.BigEndian.Uint32(buf[8:12]),
		BloomOffset: binary.BigEndian.Uint64(buf[12:20]),
		BloomSize:   binary.BigEndian.Uint32(buf[20:24]),
		EntryCount:  binary.BigEndian.Uint64(buf[24:32]),
		Magic:       binary.BigEndian.Uint64(buf[32:40]),
	}

	if r.footer.Magic != constants.MagicNumber && r.footer.Magic != constants.MagicV2 {
		return fmt.Errorf("invalid magic: %x", r.footer.Magic)
	}
	return nil
}

func (r *Reader) readIndex() error {
	buf := make([]byte, r.footer.IndexSize)
	if _, err := r.f.ReadAt(buf, int64(r.footer.IndexOffset)); err != nil {
		return fmt.Errorf("read index: %w", err)
	}

	// Skip 4-byte size header
	indexData := buf[4:]

	if r.footer.Magic == constants.MagicV2 {
		// Binary index
		var err error
		r.index, err = decodeIndex(indexData)
		return err
	}
	// Legacy JSON index
	return json.Unmarshal(indexData, &r.index)
}

func (r *Reader) readBloom() error {
	buf := make([]byte, r.footer.BloomSize)
	if _, err := r.f.ReadAt(buf, int64(r.footer.BloomOffset)); err != nil {
		return fmt.Errorf("read bloom: %w", err)
	}

	// Skip 4-byte size header
	r.bloom = UnmarshalBloomFilter(buf[4:])
	return nil
}

// Get looks up a key in the SSTable.
// Returns the entry and true if found, nil and false otherwise.
func (r *Reader) Get(key string) (*TableEntry, bool) {
	// 1. Bloom filter check
	if !r.bloom.MayContain([]byte(key)) {
		return nil, false
	}

	// 2. Binary search the index for the right block
	blockIdx := sort.Search(len(r.index), func(i int) bool {
		return r.index[i].Key > key
	}) - 1

	if blockIdx < 0 {
		blockIdx = 0
	}

	// 3. Read and search the data block
	entries, err := r.readBlock(blockIdx)
	if err != nil {
		return nil, false
	}

	// Binary search within block
	idx := sort.Search(len(entries), func(i int) bool {
		return entries[i].Key >= key
	})

	if idx < len(entries) && entries[idx].Key == key {
		e := entries[idx]
		return &e, true
	}
	return nil, false
}

// Meta returns the table's metadata.
func (r *Reader) Meta() *TableMeta {
	return r.meta
}

func (r *Reader) readBlock(blockIdx int) ([]TableEntry, error) {
	if blockIdx < 0 || blockIdx >= len(r.index) {
		return nil, fmt.Errorf("block index out of range: %d", blockIdx)
	}

	ie := r.index[blockIdx]

	// Check block cache first
	if r.cache != nil {
		if cached := r.cache.Get(r.path, ie.Offset); cached != nil {
			return cached, nil
		}
	}

	buf := make([]byte, ie.Size)
	if _, err := r.f.ReadAt(buf, int64(ie.Offset)); err != nil {
		return nil, fmt.Errorf("read block: %w", err)
	}

	var entries []TableEntry
	var err error

	if r.footer.Magic == constants.MagicV2 {
		// Binary + Snappy encoded block
		entries, err = decodeBlock(buf)
	} else {
		// Legacy JSON block: [4B: json_size][json_data]
		err = json.Unmarshal(buf[4:], &entries)
	}
	if err != nil {
		return nil, fmt.Errorf("decode block: %w", err)
	}

	// Populate cache on miss
	if r.cache != nil {
		r.cache.Put(r.path, ie.Offset, entries)
	}

	return entries, nil
}

// NewIterator creates a forward iterator over all entries.
func (r *Reader) NewIterator() *TableIterator {
	return &TableIterator{reader: r, blockIdx: 0, entryIdx: -1}
}

// Close closes the SSTable reader.
func (r *Reader) Close() error {
	return r.f.Close()
}
