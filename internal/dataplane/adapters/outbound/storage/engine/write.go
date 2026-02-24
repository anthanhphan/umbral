package engine

import (
	"fmt"
	"path/filepath"
	"sync/atomic"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/common/hlc"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/memtable"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/sstable"
	walPkg "github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/wal"

	"github.com/anthanhphan/gosdk/logger"
)

// Put stores an object, applying version-based conflict resolution.
// Returns (applied, error). applied=false if the incoming version is stale.
func (e *Engine) Put(key string, value []byte, version *pb.Version, valueHash []byte, crc uint32, tombstone bool) (bool, error) {
	if e.inMemory {
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.putInMemory(key, value, version, valueHash, crc, tombstone), nil
	}

	// FIX 1.1: Optimistic version check under RLock (allows concurrent reads).
	// Only acquire exclusive Lock for the actual WAL+memtable mutation.
	e.mu.RLock()
	stale := e.isVersionStale(key, version)
	e.mu.RUnlock()
	if stale {
		return false, nil
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	return e.putLSM(key, value, version, valueHash, crc, tombstone)
}

func (e *Engine) putInMemory(key string, value []byte, version *pb.Version, valueHash []byte, crc uint32, tombstone bool) bool {
	existing, exists := e.data[key]
	if exists {
		cmp := hlc.CompareVersions(version, existing.Version)
		if cmp <= 0 {
			return false
		}
	}

	e.data[key] = &Record{
		Key: key, Value: value, Version: version,
		ValueHash: valueHash, ValueCRC: crc, Tombstone: tombstone,
	}
	return true
}

// isVersionStale checks if the given version is older than the existing version
// for a key. Must be called under at least RLock.
func (e *Engine) isVersionStale(key string, version *pb.Version) bool {
	if existing, found := e.memtable.Get(key); found {
		return hlc.CompareVersions(version, existing.Version) <= 0
	}
	if e.immutable != nil {
		if existing, found := e.immutable.Get(key); found {
			return hlc.CompareVersions(version, existing.Version) <= 0
		}
	}
	if rec, found := e.getFromSSTables(key); found {
		return hlc.CompareVersions(version, rec.Version) <= 0
	}
	return false
}

func (e *Engine) putLSM(key string, value []byte, version *pb.Version, valueHash []byte, crc uint32, tombstone bool) (bool, error) {
	// FIX 1.3: Backpressure — reject writes if immutable flush is slow and memtable is near full.
	// Prevents unbounded memory growth under burst write workloads.
	if e.immutable != nil && e.memtable.Size() >= e.flushThreshold {
		return false, fmt.Errorf("storage backpressure: flush in progress, memtable full")
	}

	// Re-check version under exclusive lock (another writer may have won)
	if e.isVersionStale(key, version) {
		return false, nil
	}

	// Write to WAL first (durability)
	var flags uint32
	if tombstone {
		flags = 1
	}
	if err := e.wal.Append(walPkg.Entry{
		Key:       key,
		Value:     value,
		Version:   uint64(version.Hlc.PhysicalMs),
		Logical:   version.Hlc.Logical,
		Flags:     flags,
		ValueHash: valueHash,
		ValueCRC:  crc,
		WriterID:  version.WriterId,
	}); err != nil {
		return false, fmt.Errorf("WAL append: %w", err)
	}

	// Insert into memtable
	e.memtable.Put(memtable.Entry{
		Key:       key,
		Value:     value,
		Version:   version,
		ValueHash: valueHash,
		ValueCRC:  crc,
		Tombstone: tombstone,
	})

	// Check if memtable needs flushing
	if e.memtable.Size() >= e.flushThreshold {
		e.triggerFlush()
	}

	return true, nil
}

// triggerFlush freezes the active memtable and flushes it to an SSTable.
func (e *Engine) triggerFlush() {
	if !atomic.CompareAndSwapInt32(&e.flushing, 0, 1) {
		return
	}

	e.immutable = e.memtable
	e.memtable = memtable.NewSkipList()

	frozen := e.immutable // capture under lock before goroutine
	// FIX 1.3: Record which WAL segment we're at before flushing,
	// so we can truncate old segments after successful flush.
	walSeqBefore := e.wal.SegmentNum()
	go func() {
		defer atomic.StoreInt32(&e.flushing, 0)
		err := e.flushMemtable(frozen)
		e.mu.Lock()
		if err == nil {
			// FIX 1.2: Only clear immutable after successful flush.
			// If flush failed, keeping immutable ensures version checks
			// still find keys (prevents stale write acceptance).
			e.immutable = nil
		}
		e.mu.Unlock()
		if err != nil {
			logger.Errorw("flush error, retaining immutable for version safety", "error", err)
			return
		}
		// Truncate WAL segments that have been flushed to SSTable.
		if err := e.wal.TruncateBefore(walSeqBefore); err != nil {
			logger.Warnw("WAL truncation failed", "error", err)
		}
	}()
}

func (e *Engine) flushMemtable(mt *memtable.SkipList) error {
	sstDir := filepath.Join(e.dataDir, "sst")
	path := filepath.Join(sstDir, fmt.Sprintf("sst-L0-%d.sst", atomic.AddUint64(&e.nextSSTID, 1)))

	writer, err := sstable.NewWriter(path, mt.Count())
	if err != nil {
		return err
	}

	it := mt.Iterator()
	defer it.Close()

	for it.Valid() {
		entry := it.Entry()
		te := sstable.TableEntry{
			Key:       entry.Key,
			Version:   entry.Version,
			ValueHash: entry.ValueHash,
			ValueCRC:  entry.ValueCRC,
			Tombstone: entry.Tombstone,
		}

		// Value-log separation: large values go to vlog
		if len(entry.Value) > constants.ValueInlineThreshold && e.vlog != nil {
			vp, err := e.vlog.Write(entry.Value)
			if err != nil {
				return fmt.Errorf("vlog write: %w", err)
			}
			te.VPtr = &vp
		} else {
			te.Value = entry.Value
		}

		if err := writer.Add(te); err != nil {
			return err
		}
		it.Next()
	}

	meta, err := writer.Finish()
	if err != nil {
		return err
	}

	reader, err := sstable.OpenReaderWithCache(path, e.blockCache)
	if err != nil {
		return err
	}

	e.compactor.AddTable(0, reader, meta)
	return nil
}
