package sstable

import "sort"

// Iterator is the interface for sorted entry iteration.
type Iterator interface {
	SeekToFirst()
	Seek(target string)
	Valid() bool
	Entry() TableEntry
	Next()
}

// -----------------------------------------------------------------------
// Table Iterator
// -----------------------------------------------------------------------

// TableIterator iterates over SSTable entries in sorted order.
type TableIterator struct {
	reader   *Reader
	blockIdx int
	entryIdx int
	block    []TableEntry
	err      error
}

// SeekToFirst positions at the first entry.
func (it *TableIterator) SeekToFirst() {
	it.blockIdx = 0
	it.entryIdx = -1
	it.block = nil
	it.Next()
}

// Seek positions at the first entry with key >= target.
func (it *TableIterator) Seek(target string) {
	// Binary search index for starting block
	idx := sort.Search(len(it.reader.index), func(i int) bool {
		return it.reader.index[i].Key > target
	}) - 1
	if idx < 0 {
		idx = 0
	}

	it.blockIdx = idx
	it.block = nil
	it.entryIdx = -1

	// Load block and find entry
	it.loadBlock()
	if it.block == nil {
		return
	}

	// Find first entry >= target
	for i, e := range it.block {
		if e.Key >= target {
			it.entryIdx = i
			return
		}
	}

	// Not in this block, try next
	it.blockIdx++
	it.block = nil
	it.entryIdx = -1
	it.Next()
}

// Valid reports whether the iterator is positioned at a valid entry.
func (it *TableIterator) Valid() bool {
	return it.block != nil && it.entryIdx >= 0 && it.entryIdx < len(it.block)
}

// Entry returns the current entry.
func (it *TableIterator) Entry() TableEntry {
	return it.block[it.entryIdx]
}

// Next advances to the next entry.
func (it *TableIterator) Next() {
	if it.block != nil {
		it.entryIdx++
		if it.entryIdx < len(it.block) {
			return
		}
		it.blockIdx++
	}
	it.loadBlock()
}

func (it *TableIterator) loadBlock() {
	it.block = nil
	for it.blockIdx < len(it.reader.index) {
		entries, err := it.reader.readBlock(it.blockIdx)
		if err != nil {
			it.err = err
			return
		}
		if len(entries) > 0 {
			it.block = entries
			it.entryIdx = 0
			return
		}
		it.blockIdx++
	}
}

// Error returns any error encountered during iteration.
func (it *TableIterator) Error() error {
	return it.err
}

// -----------------------------------------------------------------------
// Merge Iterator
// -----------------------------------------------------------------------

// MergeIterator merges multiple sorted iterators, yielding entries
// in sorted order. For duplicate keys, newer version wins.
type MergeIterator struct {
	iters []Iterator
	heap  []int // indices into iters, min-heap by current key
}

// NewMergeIterator creates a merge iterator over the given iterators.
// Earlier iterators are considered "newer" for version conflict resolution.
func NewMergeIterator(iters ...Iterator) *MergeIterator {
	mi := &MergeIterator{iters: iters}
	// Initialize all iterators and build heap
	for i, it := range iters {
		it.SeekToFirst()
		if it.Valid() {
			mi.heap = append(mi.heap, i)
		}
	}
	mi.buildMinHeap()
	return mi
}

// Valid reports whether there are more entries.
func (mi *MergeIterator) Valid() bool {
	return len(mi.heap) > 0
}

// Entry returns the current (smallest key) entry, resolving version conflicts.
func (mi *MergeIterator) Entry() TableEntry {
	return mi.iters[mi.heap[0]].Entry()
}

// Next advances past the current key, skipping duplicates.
func (mi *MergeIterator) Next() {
	if len(mi.heap) == 0 {
		return
	}

	currentKey := mi.iters[mi.heap[0]].Entry().Key

	// Advance all iterators that have the same key
	for len(mi.heap) > 0 && mi.iters[mi.heap[0]].Valid() && mi.iters[mi.heap[0]].Entry().Key == currentKey {
		idx := mi.heap[0]
		mi.iters[idx].Next()
		if mi.iters[idx].Valid() {
			mi.siftDown(0)
		} else {
			// Remove from heap
			mi.heap[0] = mi.heap[len(mi.heap)-1]
			mi.heap = mi.heap[:len(mi.heap)-1]
			if len(mi.heap) > 0 {
				mi.siftDown(0)
			}
		}
	}
}

func (mi *MergeIterator) buildMinHeap() {
	for i := len(mi.heap)/2 - 1; i >= 0; i-- {
		mi.siftDown(i)
	}
}

func (mi *MergeIterator) siftDown(i int) {
	for {
		left := 2*i + 1
		right := 2*i + 2
		smallest := i

		if left < len(mi.heap) && mi.less(left, smallest) {
			smallest = left
		}
		if right < len(mi.heap) && mi.less(right, smallest) {
			smallest = right
		}
		if smallest == i {
			break
		}
		mi.heap[i], mi.heap[smallest] = mi.heap[smallest], mi.heap[i]
		i = smallest
	}
}

func (mi *MergeIterator) less(i, j int) bool {
	ki := mi.iters[mi.heap[i]].Entry().Key
	kj := mi.iters[mi.heap[j]].Entry().Key
	if ki != kj {
		return ki < kj
	}
	// Same key: earlier iterator index = newer data = higher priority
	return mi.heap[i] < mi.heap[j]
}

// SeekToFirst is required by Iterator interface.
func (mi *MergeIterator) SeekToFirst() {
	mi.heap = mi.heap[:0]
	for i, it := range mi.iters {
		it.SeekToFirst()
		if it.Valid() {
			mi.heap = append(mi.heap, i)
		}
	}
	mi.buildMinHeap()
}

// -----------------------------------------------------------------------
// Memtable Iterator Adapter
// -----------------------------------------------------------------------

// MemtableIteratorAdapter adapts a function-based iterator to the Iterator interface.
type MemtableIteratorAdapter struct {
	entries []TableEntry
	pos     int
}

// NewMemtableIteratorAdapter creates an adapter from a slice of entries.
func NewMemtableIteratorAdapter(entries []TableEntry) *MemtableIteratorAdapter {
	return &MemtableIteratorAdapter{entries: entries, pos: -1}
}

func (m *MemtableIteratorAdapter) SeekToFirst()      { m.pos = 0 }
func (m *MemtableIteratorAdapter) Valid() bool       { return m.pos >= 0 && m.pos < len(m.entries) }
func (m *MemtableIteratorAdapter) Entry() TableEntry { return m.entries[m.pos] }
func (m *MemtableIteratorAdapter) Next()             { m.pos++ }
func (m *MemtableIteratorAdapter) Seek(target string) {
	m.pos = sort.Search(len(m.entries), func(i int) bool {
		return m.entries[i].Key >= target
	})
}
