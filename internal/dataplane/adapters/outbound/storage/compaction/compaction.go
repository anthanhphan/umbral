// Package compaction provides background leveled compaction for the LSM tree.
// It merges SSTables from lower levels to higher levels, maintaining sorted
// runs and removing obsolete entries.
package compaction

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anthanhphan/gosdk/logger"

	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/sstable"
)

// CompactionConfig holds configurable parameters for the compaction manager.
type CompactionConfig struct {
	Strategy string // "leveled" (default) or "tiered"
}

// LevelState tracks SSTables at each level.
type LevelState struct {
	Tables []*sstable.Reader
	Meta   []*sstable.TableMeta
}

// Manager handles background compaction.
type Manager struct {
	mu         sync.Mutex
	dir        string
	levels     [constants.CompactionMaxLevels]*LevelState
	nextID     uint64
	stopCh     chan struct{}
	wg         sync.WaitGroup
	onChange   func() // Callback when levels change
	blockCache *sstable.BlockCache
	strategy   string // "leveled" or "tiered"

	compacting int32 // atomic flag
}

// NewManager creates a new compaction manager.
func NewManager(dir string, onChange func(), cache *sstable.BlockCache, cfgs ...CompactionConfig) *Manager {
	strategy := "leveled"
	if len(cfgs) > 0 && cfgs[0].Strategy != "" {
		strategy = cfgs[0].Strategy
	}
	m := &Manager{
		dir:        dir,
		stopCh:     make(chan struct{}),
		onChange:   onChange,
		blockCache: cache,
		strategy:   strategy,
	}
	for i := range m.levels {
		m.levels[i] = &LevelState{}
	}
	return m
}

// AddTable adds an SSTable to a specific level.
func (m *Manager) AddTable(level int, reader *sstable.Reader, meta *sstable.TableMeta) {
	m.mu.Lock()
	defer m.mu.Unlock()

	meta.Level = level
	meta.ID = atomic.AddUint64(&m.nextID, 1)
	m.levels[level].Tables = append(m.levels[level].Tables, reader)
	m.levels[level].Meta = append(m.levels[level].Meta, meta)
}

// GetTablesForLevel returns all readers at a given level (for reads).
func (m *Manager) GetTablesForLevel(level int) []*sstable.Reader {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make([]*sstable.Reader, len(m.levels[level].Tables))
	copy(result, m.levels[level].Tables)
	return result
}

// NumLevels returns the number of levels.
func (m *Manager) NumLevels() int {
	return constants.CompactionMaxLevels
}

// L0Count returns the number of SSTables at level 0.
func (m *Manager) L0Count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.levels[0].Tables)
}

// Start begins the background compaction loop.
func (m *Manager) Start() {
	m.wg.Add(1)
	go m.run()
}

// Stop shuts down the background compaction loop.
func (m *Manager) Stop() {
	close(m.stopCh)
	m.wg.Wait()
}

func (m *Manager) run() {
	defer m.wg.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.maybeCompact()
		}
	}
}

// MaybeCompact checks if compaction is needed and runs it.
func (m *Manager) maybeCompact() {
	if !atomic.CompareAndSwapInt32(&m.compacting, 0, 1) {
		return // Already compacting
	}
	defer atomic.StoreInt32(&m.compacting, 0)

	switch m.strategy {
	case "tiered":
		m.tieredMaybeCompact()
	default:
		m.leveledMaybeCompact()
	}
}

// leveledMaybeCompact implements the existing leveled compaction strategy.
func (m *Manager) leveledMaybeCompact() {
	// Check L0 → L1
	if m.L0Count() >= constants.L0CompactLimit {
		if err := m.compactL0(); err != nil {
			logger.Errorw("compaction: L0→L1 error", "error", err)
		}
	}

	// Check higher levels
	for level := 1; level < constants.CompactionMaxLevels-1; level++ {
		if m.levelSize(level) > m.maxLevelBytes(level) {
			if err := m.compactLevel(level); err != nil {
				logger.Errorw("compaction error",
					"src_level", level, "dst_level", level+1, "error", err)
			}
		}
	}
}

// tieredMaybeCompact implements tiered (size-tiered) compaction.
// Instead of merging L0 into L1 on every trigger, it merges L0 sorted runs
// into a single new sorted run at L0. When total L0 size exceeds a threshold,
// it promotes the merged run to L1. This reduces write amplification.
func (m *Manager) tieredMaybeCompact() {
	// Step 1: If L0 has enough files, merge them into a single L0 sorted run
	if m.L0Count() >= constants.L0CompactLimit {
		if err := m.tieredMergeL0(); err != nil {
			logger.Errorw("tiered compaction: L0 merge error", "error", err)
		}
	}

	// Step 2: If total L0 size exceeds threshold, promote to L1 (leveled merge)
	if m.levelSize(0) > constants.TieredL0SizeLimit {
		if err := m.compactL0(); err != nil {
			logger.Errorw("tiered compaction: L0→L1 promote error", "error", err)
		}
	}

	// Step 3: Higher levels still use leveled compaction for read efficiency
	for level := 1; level < constants.CompactionMaxLevels-1; level++ {
		if m.levelSize(level) > m.maxLevelBytes(level) {
			if err := m.compactLevel(level); err != nil {
				logger.Errorw("compaction error",
					"src_level", level, "dst_level", level+1, "error", err)
			}
		}
	}
}

// tieredMergeL0 merges all L0 sorted runs into a single L0 sorted run.
// This is the core of tiered compaction: no merge with L1, just consolidation.
func (m *Manager) tieredMergeL0() error {
	m.mu.Lock()
	if len(m.levels[0].Tables) < constants.L0CompactLimit {
		m.mu.Unlock()
		return nil
	}

	l0Tables := make([]*sstable.Reader, len(m.levels[0].Tables))
	l0Meta := make([]*sstable.TableMeta, len(m.levels[0].Meta))
	copy(l0Tables, m.levels[0].Tables)
	copy(l0Meta, m.levels[0].Meta)

	compactedIDs := make(map[uint64]bool, len(l0Meta))
	for _, meta := range l0Meta {
		compactedIDs[meta.ID] = true
	}
	m.mu.Unlock()

	// Merge all L0 into a single new L0 sorted run
	iters := make([]sstable.Iterator, 0)
	for i := len(l0Tables) - 1; i >= 0; i-- {
		iters = append(iters, l0Tables[i].NewIterator())
	}

	newPath := filepath.Join(m.dir, fmt.Sprintf("sst-L0-%d.sst", atomic.AddUint64(&m.nextID, 1)))

	newReader, newMeta, err := m.mergeTables(iters, newPath, int(m.estimateEntries(l0Meta)))
	if err != nil {
		return err
	}

	// Swap: remove old L0 tables, add merged one
	m.mu.Lock()
	for _, t := range l0Tables {
		_ = t.Close()
	}
	for _, meta := range l0Meta {
		_ = os.Remove(meta.Path)
	}

	m.levels[0] = filterLevel(m.levels[0], compactedIDs)
	newMeta.Level = 0
	newMeta.ID = atomic.AddUint64(&m.nextID, 1)
	m.levels[0].Tables = append(m.levels[0].Tables, newReader)
	m.levels[0].Meta = append(m.levels[0].Meta, newMeta)
	m.mu.Unlock()

	if m.onChange != nil {
		m.onChange()
	}

	logger.Infow("tiered compaction: L0 merge complete",
		"merged_files", len(l0Tables), "new_file", filepath.Base(newPath))
	return nil
}

func (m *Manager) levelSize(level int) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	var total int64
	for _, meta := range m.levels[level].Meta {
		total += meta.FileSize
	}
	return total
}

func (m *Manager) maxLevelBytes(level int) int64 {
	result := int64(constants.L1MaxBytes)
	for i := 1; i < level; i++ {
		result *= constants.CompactionSizeRatio
	}
	return result
}

func (m *Manager) compactL0() error {
	m.mu.Lock()
	// Snapshot tables and their IDs for compaction.
	// FIX: Track IDs so we only remove these specific tables after compaction,
	// preserving any tables added by concurrent memtable flushes.
	l0Tables := make([]*sstable.Reader, len(m.levels[0].Tables))
	l0Meta := make([]*sstable.TableMeta, len(m.levels[0].Meta))
	copy(l0Tables, m.levels[0].Tables)
	copy(l0Meta, m.levels[0].Meta)
	l1Tables := make([]*sstable.Reader, len(m.levels[1].Tables))
	l1Meta := make([]*sstable.TableMeta, len(m.levels[1].Meta))
	copy(l1Tables, m.levels[1].Tables)
	copy(l1Meta, m.levels[1].Meta)

	compactedL0IDs := make(map[uint64]bool, len(l0Meta))
	for _, meta := range l0Meta {
		compactedL0IDs[meta.ID] = true
	}
	compactedL1IDs := make(map[uint64]bool, len(l1Meta))
	for _, meta := range l1Meta {
		compactedL1IDs[meta.ID] = true
	}
	m.mu.Unlock()

	if len(l0Tables) == 0 {
		return nil
	}

	// Build iterators: L0 tables in reverse order (newest first) + L1 tables
	iters := make([]sstable.Iterator, 0)
	for i := len(l0Tables) - 1; i >= 0; i-- {
		it := l0Tables[i].NewIterator()
		iters = append(iters, it)
	}
	for _, t := range l1Tables {
		it := t.NewIterator()
		iters = append(iters, it)
	}

	// Merge all into new L1 SSTable
	newPath := filepath.Join(m.dir, fmt.Sprintf("sst-L1-%d.sst", atomic.AddUint64(&m.nextID, 1)))

	newReader, newMeta, err := m.mergeTables(iters, newPath, int(m.estimateEntries(l0Meta)+m.estimateEntries(l1Meta)))
	if err != nil {
		return err
	}

	// Swap atomically — only remove tables that participated in compaction
	m.mu.Lock()
	// Close and remove compacted tables
	for _, t := range l0Tables {
		_ = t.Close()
	}
	for _, t := range l1Tables {
		_ = t.Close()
	}
	for _, meta := range l0Meta {
		_ = os.Remove(meta.Path)
	}
	for _, meta := range l1Meta {
		_ = os.Remove(meta.Path)
	}

	// FIX: Filter out only the compacted tables, preserving any new ones
	m.levels[0] = filterLevel(m.levels[0], compactedL0IDs)
	m.levels[1] = filterLevel(m.levels[1], compactedL1IDs)
	// Add the new merged table to L1
	newMeta.Level = 1
	newMeta.ID = atomic.AddUint64(&m.nextID, 1)
	m.levels[1].Tables = append(m.levels[1].Tables, newReader)
	m.levels[1].Meta = append(m.levels[1].Meta, newMeta)
	m.mu.Unlock()

	if m.onChange != nil {
		m.onChange()
	}

	logger.Infow("compaction: L0→L1 complete",
		"l0_files", len(l0Tables), "new_file", filepath.Base(newPath))
	return nil
}

func (m *Manager) compactLevel(level int) error {
	m.mu.Lock()
	// FIX: Snapshot and track IDs of tables participating in compaction
	srcTables := make([]*sstable.Reader, len(m.levels[level].Tables))
	srcMeta := make([]*sstable.TableMeta, len(m.levels[level].Meta))
	copy(srcTables, m.levels[level].Tables)
	copy(srcMeta, m.levels[level].Meta)
	dstTables := make([]*sstable.Reader, len(m.levels[level+1].Tables))
	dstMeta := make([]*sstable.TableMeta, len(m.levels[level+1].Meta))
	copy(dstTables, m.levels[level+1].Tables)
	copy(dstMeta, m.levels[level+1].Meta)

	compactedSrcIDs := make(map[uint64]bool, len(srcMeta))
	for _, meta := range srcMeta {
		compactedSrcIDs[meta.ID] = true
	}
	compactedDstIDs := make(map[uint64]bool, len(dstMeta))
	for _, meta := range dstMeta {
		compactedDstIDs[meta.ID] = true
	}
	m.mu.Unlock()

	if len(srcTables) == 0 {
		return nil
	}

	// Pick the table with the smallest key range to compact
	// For simplicity, compact all of src into dst
	iters := make([]sstable.Iterator, 0)
	for _, t := range srcTables {
		iters = append(iters, t.NewIterator())
	}
	for _, t := range dstTables {
		iters = append(iters, t.NewIterator())
	}

	newPath := filepath.Join(m.dir, fmt.Sprintf("sst-L%d-%d.sst", level+1, atomic.AddUint64(&m.nextID, 1)))

	newReader, newMeta, err := m.mergeTables(iters, newPath, int(m.estimateEntries(srcMeta)+m.estimateEntries(dstMeta)))
	if err != nil {
		return err
	}

	// Swap atomically
	m.mu.Lock()
	for _, t := range srcTables {
		_ = t.Close()
	}
	for _, t := range dstTables {
		_ = t.Close()
	}
	for _, meta := range srcMeta {
		_ = os.Remove(meta.Path)
	}
	for _, meta := range dstMeta {
		_ = os.Remove(meta.Path)
	}

	m.levels[level] = filterLevel(m.levels[level], compactedSrcIDs)
	m.levels[level+1] = filterLevel(m.levels[level+1], compactedDstIDs)

	newMeta.Level = level + 1
	newMeta.ID = atomic.AddUint64(&m.nextID, 1)
	m.levels[level+1].Tables = append(m.levels[level+1].Tables, newReader)
	m.levels[level+1].Meta = append(m.levels[level+1].Meta, newMeta)
	m.mu.Unlock()

	if m.onChange != nil {
		m.onChange()
	}

	logger.Infow("compaction: leveled merge complete",
		"level", level, "new_file", filepath.Base(newPath))
	return nil
}

func (m *Manager) mergeTables(iters []sstable.Iterator, newPath string, estimatedEntries int) (*sstable.Reader, *sstable.TableMeta, error) {
	merged := sstable.NewMergeIterator(iters...)
	writer, err := sstable.NewWriter(newPath, estimatedEntries)
	if err != nil {
		return nil, nil, err
	}

	for merged.SeekToFirst(); merged.Valid(); merged.Next() {
		if err := writer.Add(merged.Entry()); err != nil {
			return nil, nil, err
		}
	}

	newMeta, err := writer.Finish()
	if err != nil {
		return nil, nil, err
	}

	newReader, err := sstable.OpenReaderWithCache(newPath, m.blockCache)
	if err != nil {
		return nil, nil, err
	}

	return newReader, newMeta, nil
}

func (m *Manager) estimateEntries(metas []*sstable.TableMeta) uint64 {
	var total uint64
	for _, meta := range metas {
		total += meta.NumEntries
	}
	return total
}

// filterLevel removes tables with the given IDs from a level, returning a new
// LevelState containing only tables that were NOT part of the compaction.
// This prevents data loss when memtable flushes add new L0 tables during compaction.
func filterLevel(ls *LevelState, removeIDs map[uint64]bool) *LevelState {
	result := &LevelState{}
	for i, meta := range ls.Meta {
		if !removeIDs[meta.ID] {
			result.Tables = append(result.Tables, ls.Tables[i])
			result.Meta = append(result.Meta, meta)
		}
	}
	return result
}

// LoadExisting loads existing SSTable files from disk.
func (m *Manager) LoadExisting() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for level := 0; level < constants.CompactionMaxLevels; level++ {
		pattern := filepath.Join(m.dir, fmt.Sprintf("sst-L%d-*.sst", level))
		files, _ := filepath.Glob(pattern)
		sort.Strings(files)

		for _, path := range files {
			reader, err := sstable.OpenReaderWithCache(path, m.blockCache)
			if err != nil {
				logger.Warnw("compaction: skip corrupt SSTable",
					"path", path, "error", err)
				continue
			}
			meta := reader.Meta()
			meta.Level = level
			meta.ID = atomic.AddUint64(&m.nextID, 1)

			m.levels[level].Tables = append(m.levels[level].Tables, reader)
			m.levels[level].Meta = append(m.levels[level].Meta, meta)
		}
	}
	return nil
}

// Close closes all open SSTable readers.
func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, ls := range m.levels {
		for _, t := range ls.Tables {
			_ = t.Close()
		}
	}
}
