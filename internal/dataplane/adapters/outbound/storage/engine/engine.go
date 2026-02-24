// Package engine provides the node-local storage engine for Umbral.
// It implements an LSM tree with value-log separation:
//   - WAL for crash recovery
//   - Skip list memtable for fast writes
//   - SSTables on disk for persistent sorted storage
//   - Value log for large values (avoids compaction rewrite)
//   - Bloom filters for fast negative lookups
//   - Leveled compaction for space efficiency
package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/compaction"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/memtable"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/sstable"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/vlog"
	walPkg "github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/wal"
)

// Record represents a stored object with its version metadata.
type Record struct {
	Key       string
	Value     []byte
	Version   *pb.Version
	ValueHash []byte
	ValueCRC  uint32
	Tombstone bool
}

// Engine is the node-local storage engine backed by an LSM tree.

// EngineConfig holds configurable parameters for the storage engine.
type EngineConfig struct {
	BlockCacheSizeMB    int    // default 256
	MemtableFlushSizeMB int    // default 64
	CompactionStrategy  string // "leveled" or "tiered"
}

func (c EngineConfig) blockCacheBytes() int64 {
	if c.BlockCacheSizeMB <= 0 {
		return 256 * 1024 * 1024
	}
	return int64(c.BlockCacheSizeMB) * 1024 * 1024
}

func (c EngineConfig) flushThresholdBytes() int64 {
	if c.MemtableFlushSizeMB <= 0 {
		return 64 * 1024 * 1024
	}
	return int64(c.MemtableFlushSizeMB) * 1024 * 1024
}

type Engine struct {
	mu             sync.RWMutex
	dataDir        string
	wal            *walPkg.WAL
	memtable       *memtable.SkipList // active memtable
	immutable      *memtable.SkipList // frozen memtable being flushed
	vlog           *vlog.VLog
	compactor      *compaction.Manager
	blockCache     *sstable.BlockCache // shared SSTable block cache
	flushing       int32               // atomic flag
	nextSSTID      uint64              // monotonic counter for SSTable filenames
	flushThreshold int64               // configurable memtable flush threshold

	// In-memory fallback (for testing with dataDir="")
	inMemory bool
	data     map[string]*Record
}

// NewEngine creates a new storage engine.
// dataDir is the directory for persistent files. Pass "" for in-memory only (testing).
func NewEngine(dataDir string, cfgs ...EngineConfig) (*Engine, error) {
	var cfg EngineConfig
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}

	if dataDir == "" {
		// In-memory mode for testing
		return &Engine{
			inMemory:       true,
			data:           make(map[string]*Record),
			memtable:       memtable.NewSkipList(),
			flushThreshold: cfg.flushThresholdBytes(),
		}, nil
	}

	e := &Engine{
		dataDir:        dataDir,
		memtable:       memtable.NewSkipList(),
		blockCache:     sstable.NewBlockCache(cfg.blockCacheBytes()),
		flushThreshold: cfg.flushThresholdBytes(),
	}

	// Initialize WAL
	walDir := filepath.Join(dataDir, "wal")
	w, err := walPkg.NewWAL(walDir, 64*1024*1024)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}
	e.wal = w

	// Initialize value log
	vlogDir := filepath.Join(dataDir, "vlog")
	vl, err := vlog.NewVLog(vlogDir, 1<<30)
	if err != nil {
		return nil, fmt.Errorf("open vlog: %w", err)
	}
	e.vlog = vl

	// Initialize compaction manager
	sstDir := filepath.Join(dataDir, "sst")
	if err := os.MkdirAll(sstDir, 0o755); err != nil {
		return nil, fmt.Errorf("create sst dir: %w", err)
	}
	e.compactor = compaction.NewManager(sstDir, nil, e.blockCache, compaction.CompactionConfig{
		Strategy: cfg.CompactionStrategy,
	})

	// Load existing SSTables
	if err := e.compactor.LoadExisting(); err != nil {
		return nil, fmt.Errorf("load SSTables: %w", err)
	}

	// Recover from WAL into memtable
	entries, err := walPkg.Recover(walDir)
	if err != nil {
		return nil, fmt.Errorf("recover WAL: %w", err)
	}
	for _, entry := range entries {
		e.memtable.Put(memtable.Entry{
			Key:   entry.Key,
			Value: entry.Value,
			Version: &pb.Version{
				Hlc: &pb.HLC{
					PhysicalMs: int64(entry.Version),
					Logical:    entry.Logical,
				},
				WriterId: entry.WriterID,
			},
			ValueHash: entry.ValueHash,
			ValueCRC:  entry.ValueCRC,
			Tombstone: entry.Flags&1 != 0,
		})
	}

	// Start background compaction
	e.compactor.Start()

	return e, nil
}

// Close closes the engine and all its components.
func (e *Engine) Close() error {
	if e.inMemory {
		return nil
	}

	var errs []error
	if e.compactor != nil {
		e.compactor.Stop()
		e.compactor.Close()
	}
	if e.vlog != nil {
		if err := e.vlog.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close vlog: %w", err))
		}
	}
	if e.wal != nil {
		if err := e.wal.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close wal: %w", err))
		}
	}
	return errors.Join(errs...)
}

// RecordCount returns the number of records (for testing/metrics).
func (e *Engine) RecordCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.inMemory {
		return len(e.data)
	}

	count := e.memtable.Count()
	if e.immutable != nil {
		count += e.immutable.Count()
	}
	// Note: doesn't count SSTable entries for simplicity
	return count
}

// DataDir returns the path to the storage engine's data directory.
func (e *Engine) DataDir() string {
	return e.dataDir
}
