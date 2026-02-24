package engine

import (
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/memtable"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/sstable"
)

// Get retrieves an object by key.
// Returns (record, found, error).
func (e *Engine) Get(key string) (*Record, bool, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.inMemory {
		rec, ok := e.data[key]
		return rec, ok, nil
	}

	// 1. Check active memtable
	if entry, found := e.memtable.Get(key); found {
		return e.entryToRecord(entry), true, nil
	}

	// 2. Check immutable memtable
	if e.immutable != nil {
		if entry, found := e.immutable.Get(key); found {
			return e.entryToRecord(entry), true, nil
		}
	}

	// 3. Check SSTables
	if rec, found := e.getFromSSTables(key); found {
		return rec, true, nil
	}

	return nil, false, nil
}

func (e *Engine) getFromSSTables(key string) (*Record, bool) {
	if e.compactor == nil {
		return nil, false
	}

	// Search L0 first (newest), then L1, L2, etc.
	for level := 0; level < e.compactor.NumLevels(); level++ {
		tables := e.compactor.GetTablesForLevel(level)

		if level == 0 {
			// L0 tables may overlap — search newest first (reverse order)
			for i := len(tables) - 1; i >= 0; i-- {
				if entry, found := tables[i].Get(key); found {
					return e.tableEntryToRecord(entry), true
				}
			}
		} else {
			// L1+ are non-overlapping — binary search for the right table
			for _, t := range tables {
				meta := t.Meta()
				if key >= meta.MinKey && key <= meta.MaxKey {
					if entry, found := t.Get(key); found {
						return e.tableEntryToRecord(entry), true
					}
				}
			}
		}
	}
	return nil, false
}

func (e *Engine) entryToRecord(entry *memtable.Entry) *Record {
	return &Record{
		Key:       entry.Key,
		Value:     entry.Value,
		Version:   entry.Version,
		ValueHash: entry.ValueHash,
		ValueCRC:  entry.ValueCRC,
		Tombstone: entry.Tombstone,
	}
}

func (e *Engine) tableEntryToRecord(entry *sstable.TableEntry) *Record {
	rec := &Record{
		Key:       entry.Key,
		Version:   entry.Version,
		ValueHash: entry.ValueHash,
		ValueCRC:  entry.ValueCRC,
		Tombstone: entry.Tombstone,
	}

	if entry.VPtr != nil && e.vlog != nil {
		// Read value from vlog
		val, err := e.vlog.Read(*entry.VPtr)
		if err == nil {
			rec.Value = val
		}
	} else {
		rec.Value = entry.Value
	}

	return rec
}

// tableEntryToMeta converts a TableEntry to Record metadata without reading the
// value from vlog. Used by Exists() for fast metadata-only lookups.
func (e *Engine) tableEntryToMeta(entry *sstable.TableEntry) *Record {
	return &Record{
		Key:       entry.Key,
		Version:   entry.Version,
		ValueHash: entry.ValueHash,
		ValueCRC:  entry.ValueCRC,
		Tombstone: entry.Tombstone,
		// Value intentionally omitted — no vlog read
	}
}

// Exists checks whether a key exists and returns its metadata (version, tombstone)
// without reading the full value from vlog. This is faster than Get for version
// conflict checks or existence probes.
func (e *Engine) Exists(key string) (*Record, bool, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.inMemory {
		rec, ok := e.data[key]
		return rec, ok, nil
	}

	// 1. Check active memtable
	if entry, found := e.memtable.Get(key); found {
		return e.entryToRecord(entry), true, nil
	}

	// 2. Check immutable memtable
	if e.immutable != nil {
		if entry, found := e.immutable.Get(key); found {
			return e.entryToRecord(entry), true, nil
		}
	}

	// 3. Check SSTables — metadata only, no vlog read
	if rec, found := e.existsInSSTables(key); found {
		return rec, true, nil
	}

	return nil, false, nil
}

// existsInSSTables checks SSTables for key metadata without reading vlog values.
func (e *Engine) existsInSSTables(key string) (*Record, bool) {
	if e.compactor == nil {
		return nil, false
	}

	for level := 0; level < e.compactor.NumLevels(); level++ {
		tables := e.compactor.GetTablesForLevel(level)

		if level == 0 {
			for i := len(tables) - 1; i >= 0; i-- {
				if entry, found := tables[i].Get(key); found {
					return e.tableEntryToMeta(entry), true
				}
			}
		} else {
			for _, t := range tables {
				meta := t.Meta()
				if key >= meta.MinKey && key <= meta.MaxKey {
					if entry, found := t.Get(key); found {
						return e.tableEntryToMeta(entry), true
					}
				}
			}
		}
	}
	return nil, false
}
