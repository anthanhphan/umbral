// Package memtable provides a sorted in-memory data structure for the LSM tree.
// It implements a skip list for O(log n) insert/search with ordered iteration.
package memtable

import (
	"math/rand"
	"sync"
	"sync/atomic"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/common/hlc"
)

// Entry represents a key-value entry in the memtable.
type Entry struct {
	Key       string
	Value     []byte
	Version   *pb.Version
	ValueHash []byte
	ValueCRC  uint32
	Tombstone bool
}

// node is a skip list node.
type node struct {
	entry Entry
	next  [constants.SkipListMaxLevel]*node // fixed array instead of slice to avoid GC allocation overhead
}

// SkipList is a concurrent sorted skip list used as the active memtable.
type SkipList struct {
	mu    sync.RWMutex
	head  *node
	level int // current max level
	count int
	size  int64      // approximate byte size
	rng   *rand.Rand // not thread-safe; only called under mu write lock
}

// NewSkipList creates a new empty skip list.
func NewSkipList() *SkipList {
	return &SkipList{
		head:  &node{},
		level: 1,
		rng:   rand.New(rand.NewSource(rand.Int63())),
	}
}

// Put inserts or updates a key in the skip list with version conflict resolution.
// Returns true if the entry was applied (newer version wins).
func (sl *SkipList) Put(e Entry) bool {
	sl.mu.Lock()
	defer sl.mu.Unlock()

	update := make([]*node, constants.SkipListMaxLevel)
	current := sl.head

	// Find position from top level down
	for i := sl.level - 1; i >= 0; i-- {
		for current.next[i] != nil && current.next[i].entry.Key < e.Key {
			current = current.next[i]
		}
		update[i] = current
	}

	// Check if key exists
	target := current.next[0]
	if target != nil && target.entry.Key == e.Key {
		// Version conflict resolution: newer wins
		cmp := hlc.CompareVersions(e.Version, target.entry.Version)
		if cmp <= 0 {
			return false // incoming is stale or same
		}
		// Update in place
		oldSize := entrySize(&target.entry)
		target.entry = e
		atomic.AddInt64(&sl.size, int64(entrySize(&e)-oldSize))
		return true
	}

	// Insert new node
	newLevel := sl.randomLevel()
	if newLevel > sl.level {
		for i := sl.level; i < newLevel; i++ {
			update[i] = sl.head
		}
		sl.level = newLevel
	}

	newNode := &node{
		entry: e,
	}

	for i := 0; i < newLevel; i++ {
		newNode.next[i] = update[i].next[i]
		update[i].next[i] = newNode
	}

	sl.count++
	atomic.AddInt64(&sl.size, int64(entrySize(&e)))
	return true
}

// Get retrieves an entry by key.
func (sl *SkipList) Get(key string) (*Entry, bool) {
	sl.mu.RLock()
	defer sl.mu.RUnlock()

	current := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		for current.next[i] != nil && current.next[i].entry.Key < key {
			current = current.next[i]
		}
	}

	target := current.next[0]
	if target != nil && target.entry.Key == key {
		e := target.entry
		return &e, true
	}
	return nil, false
}

// Size returns the approximate byte size of the memtable.
func (sl *SkipList) Size() int64 {
	return atomic.LoadInt64(&sl.size)
}

// Count returns the number of entries.
func (sl *SkipList) Count() int {
	sl.mu.RLock()
	defer sl.mu.RUnlock()
	return sl.count
}

// Iterator returns a forward iterator over all entries in sorted order.
func (sl *SkipList) Iterator() *SkipListIterator {
	sl.mu.RLock()
	return &SkipListIterator{
		sl:      sl,
		current: sl.head.next[0],
	}
}

// SkipListIterator iterates over skip list entries in sorted order.
type SkipListIterator struct {
	sl      *SkipList
	current *node
}

// Valid returns true if the iterator is positioned at a valid entry.
func (it *SkipListIterator) Valid() bool {
	return it.current != nil
}

// Entry returns the current entry.
func (it *SkipListIterator) Entry() Entry {
	return it.current.entry
}

// Next advances the iterator.
func (it *SkipListIterator) Next() {
	if it.current != nil {
		it.current = it.current.next[0]
	}
}

// Close releases the read lock.
func (it *SkipListIterator) Close() {
	it.sl.mu.RUnlock()
}

// Seek positions the iterator at the first entry with key >= target.
// This uses the skip list's multi-level structure for O(log n) seek.
func (it *SkipListIterator) Seek(target string) {
	current := it.sl.head
	for i := it.sl.level - 1; i >= 0; i-- {
		for current.next[i] != nil && current.next[i].entry.Key < target {
			current = current.next[i]
		}
	}
	it.current = current.next[0] // first key >= target
}

func (sl *SkipList) randomLevel() int {
	level := 1
	for level < constants.SkipListMaxLevel && sl.rng.Float64() < constants.SkipListProbability {
		level++
	}
	return level
}

func entrySize(e *Entry) int {
	return len(e.Key) + len(e.Value) + len(e.ValueHash) + 64 // 64 for overhead
}
