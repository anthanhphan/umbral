package sstable

import (
	"sync"
	"sync/atomic"

	"github.com/anthanhphan/umbral/internal/common/constants"
)

// BlockCache is a sharded LRU cache for decoded SSTable data blocks.
// It avoids repeated disk I/O and Snappy decompression for hot blocks.
//
// Cache key = (sstable path, block offset).
// Cache value = decoded []TableEntry.
type BlockCache struct {
	shards   [constants.NumCacheShards]cacheShard
	maxBytes int64
	curBytes int64 // atomic
}

type cacheKey struct {
	path   string
	offset uint64
}

type cacheEntry struct {
	key     cacheKey
	entries []TableEntry
	size    int64 // estimated memory size
	used    int64 // access count for clock-sweep
}

type cacheShard struct {
	mu    sync.RWMutex
	items map[cacheKey]*cacheEntry
	clock int // clock-sweep hand position
	keys  []cacheKey
}

// NewBlockCache creates a block cache with the given maximum size in bytes.
func NewBlockCache(maxBytes int64) *BlockCache {
	if maxBytes <= 0 {
		maxBytes = 256 * 1024 * 1024 // 256 MiB default
	}
	bc := &BlockCache{maxBytes: maxBytes}
	for i := range bc.shards {
		bc.shards[i].items = make(map[cacheKey]*cacheEntry)
	}
	return bc
}

func (bc *BlockCache) shard(path string, offset uint64) *cacheShard {
	// Simple hash: fnv-inspired mix of path hash + offset
	h := uint64(14695981039346656037) // FNV offset basis
	for i := 0; i < len(path); i++ {
		h ^= uint64(path[i])
		h *= 1099511628211 // FNV prime
	}
	h ^= offset
	return &bc.shards[h%constants.NumCacheShards]
}

// Get retrieves a cached block. Returns nil if not found.
func (bc *BlockCache) Get(path string, offset uint64) []TableEntry {
	key := cacheKey{path: path, offset: offset}
	s := bc.shard(path, offset)

	s.mu.RLock()
	entry, ok := s.items[key]
	s.mu.RUnlock()

	if !ok {
		return nil
	}

	atomic.AddInt64(&entry.used, 1)
	return entry.entries
}

// Put inserts a block into the cache. Evicts entries if over capacity.
func (bc *BlockCache) Put(path string, offset uint64, entries []TableEntry) {
	key := cacheKey{path: path, offset: offset}
	s := bc.shard(path, offset)

	// Estimate size
	size := int64(64) // overhead
	for _, e := range entries {
		size += int64(len(e.Key) + len(e.Value) + len(e.ValueHash) + 128)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Don't replace if already cached
	if _, exists := s.items[key]; exists {
		return
	}

	// Evict if over capacity (approximate clock-sweep within shard)
	for atomic.LoadInt64(&bc.curBytes)+size > bc.maxBytes && len(s.keys) > 0 {
		if s.clock >= len(s.keys) {
			s.clock = 0
		}
		evictKey := s.keys[s.clock]
		evictEntry, ok := s.items[evictKey]
		if !ok {
			// Stale key — remove from list
			s.keys = append(s.keys[:s.clock], s.keys[s.clock+1:]...)
			continue
		}
		if atomic.LoadInt64(&evictEntry.used) > 0 {
			// Recently used — give it another chance
			atomic.StoreInt64(&evictEntry.used, 0)
			s.clock++
			continue
		}
		// Evict
		delete(s.items, evictKey)
		s.keys = append(s.keys[:s.clock], s.keys[s.clock+1:]...)
		atomic.AddInt64(&bc.curBytes, -evictEntry.size)
	}

	s.items[key] = &cacheEntry{
		key:     key,
		entries: entries,
		size:    size,
		used:    1,
	}
	s.keys = append(s.keys, key)
	atomic.AddInt64(&bc.curBytes, size)
}

// Size returns the approximate current cache size in bytes.
func (bc *BlockCache) Size() int64 {
	return atomic.LoadInt64(&bc.curBytes)
}
