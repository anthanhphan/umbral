package engine

import (
	"sort"
	"strings"

	"github.com/anthanhphan/umbral/pkg/hash"
)

// ScanRange returns all records whose keys fall within the given token range.
// tokenFn is a function that maps a key to its token for range checking.
func (e *Engine) ScanRange(startTokenExcl, endTokenIncl uint64, tokenFn func(string) uint64) ([]*Record, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.inMemory {
		return e.scanRangeInMemory(startTokenExcl, endTokenIncl, tokenFn), nil
	}

	return e.scanRangeLSM(startTokenExcl, endTokenIncl, tokenFn), nil
}

func (e *Engine) scanRangeInMemory(startTokenExcl, endTokenIncl uint64, tokenFn func(string) uint64) []*Record {
	var results []*Record
	for key, rec := range e.data {
		token := tokenFn(key)
		if inRange(token, startTokenExcl, endTokenIncl) && !rec.Tombstone {
			results = append(results, rec)
		}
	}
	sort.Slice(results, func(i, j int) bool { return results[i].Key < results[j].Key })
	return results
}

func (e *Engine) scanRangeLSM(startTokenExcl, endTokenIncl uint64, tokenFn func(string) uint64) []*Record {
	seen := make(map[string]*Record)

	e.scanActiveMemtableRange(seen, startTokenExcl, endTokenIncl, tokenFn)
	e.scanImmutableMemtableRange(seen, startTokenExcl, endTokenIncl, tokenFn)
	e.scanSSTablesRange(seen, startTokenExcl, endTokenIncl, tokenFn)

	return filterTombstonesAndSort(seen)
}

func (e *Engine) scanActiveMemtableRange(seen map[string]*Record, startExcl, endIncl uint64, tokenFn func(string) uint64) {
	if e.memtable == nil {
		return
	}
	it := e.memtable.Iterator()
	defer it.Close()
	for it.Valid() {
		entry := it.Entry()
		token := tokenFn(entry.Key)
		if inRange(token, startExcl, endIncl) {
			if _, exists := seen[entry.Key]; !exists {
				seen[entry.Key] = e.entryToRecord(&entry)
			}
		}
		it.Next()
	}
}

func (e *Engine) scanImmutableMemtableRange(seen map[string]*Record, startExcl, endIncl uint64, tokenFn func(string) uint64) {
	if e.immutable == nil {
		return
	}
	it := e.immutable.Iterator()
	defer it.Close()
	for it.Valid() {
		entry := it.Entry()
		token := tokenFn(entry.Key)
		if inRange(token, startExcl, endIncl) {
			if _, exists := seen[entry.Key]; !exists {
				seen[entry.Key] = e.entryToRecord(&entry)
			}
		}
		it.Next()
	}
}

func (e *Engine) scanSSTablesRange(seen map[string]*Record, startExcl, endIncl uint64, tokenFn func(string) uint64) {
	if e.compactor == nil {
		return
	}
	for level := 0; level < e.compactor.NumLevels(); level++ {
		tables := e.compactor.GetTablesForLevel(level)
		for _, t := range tables {
			sit := t.NewIterator()
			sit.SeekToFirst()
			for sit.Valid() {
				entry := sit.Entry()
				token := tokenFn(entry.Key)
				if inRange(token, startExcl, endIncl) {
					if _, exists := seen[entry.Key]; !exists {
						seen[entry.Key] = e.tableEntryToRecord(&entry)
					}
				}
				sit.Next()
			}
		}
	}
}

func filterTombstonesAndSort(seen map[string]*Record) []*Record {
	var results []*Record
	for _, rec := range seen {
		if !rec.Tombstone {
			results = append(results, rec)
		}
	}
	sort.Slice(results, func(i, j int) bool { return results[i].Key < results[j].Key })
	return results
}

// ScanPrefix returns all records whose keys have the given prefix.
func (e *Engine) ScanPrefix(prefix string) ([]*Record, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.inMemory {
		return e.scanPrefixInMemory(prefix), nil
	}

	return e.scanPrefixLSM(prefix), nil
}

func (e *Engine) scanPrefixInMemory(prefix string) []*Record {
	var results []*Record
	for key, rec := range e.data {
		if strings.HasPrefix(key, prefix) {
			results = append(results, rec)
		}
	}
	sort.Slice(results, func(i, j int) bool { return results[i].Key < results[j].Key })
	return results
}

func (e *Engine) scanPrefixLSM(prefix string) []*Record {
	seen := make(map[string]*Record)

	e.scanActiveMemtablePrefix(seen, prefix)
	e.scanImmutableMemtablePrefix(seen, prefix)
	e.scanSSTablesPrefix(seen, prefix)

	return filterTombstonesAndSort(seen)
}

func (e *Engine) scanActiveMemtablePrefix(seen map[string]*Record, prefix string) {
	if e.memtable == nil {
		return
	}
	it := e.memtable.Iterator()
	defer it.Close()
	it.Seek(prefix)
	for it.Valid() {
		entry := it.Entry()
		if !strings.HasPrefix(entry.Key, prefix) {
			break
		}
		if _, exists := seen[entry.Key]; !exists {
			seen[entry.Key] = e.entryToRecord(&entry)
		}
		it.Next()
	}
}

func (e *Engine) scanImmutableMemtablePrefix(seen map[string]*Record, prefix string) {
	if e.immutable == nil {
		return
	}
	it := e.immutable.Iterator()
	defer it.Close()
	it.Seek(prefix)
	for it.Valid() {
		entry := it.Entry()
		if !strings.HasPrefix(entry.Key, prefix) {
			break
		}
		if _, exists := seen[entry.Key]; !exists {
			seen[entry.Key] = e.entryToRecord(&entry)
		}
		it.Next()
	}
}

func (e *Engine) scanSSTablesPrefix(seen map[string]*Record, prefix string) {
	if e.compactor == nil {
		return
	}
	for level := 0; level < e.compactor.NumLevels(); level++ {
		tables := e.compactor.GetTablesForLevel(level)
		for _, t := range tables {
			sit := t.NewIterator()
			sit.Seek(prefix)
			for sit.Valid() {
				entry := sit.Entry()
				if !strings.HasPrefix(entry.Key, prefix) {
					break
				}
				if _, exists := seen[entry.Key]; !exists {
					seen[entry.Key] = e.tableEntryToRecord(&entry)
				}
				sit.Next()
			}
		}
	}
}

// inRange checks if a token falls in the range (start, end].
// Handles wrap-around when start > end.
func inRange(token, startExcl, endIncl uint64) bool {
	return hash.TokenInRange(token, startExcl, endIncl)
}
