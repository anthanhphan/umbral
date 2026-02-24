// Package hints implements hinted handoff for the Data Plane.
// When a replica is unreachable during a write, a hint is stored locally
// and delivered when the target comes back online.
package hintstore

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// Hint represents a stored hint for a temporarily unavailable replica.
type Hint struct {
	TargetNodeID string           `json:"target_node_id"`
	Record       *pb.ObjectRecord `json:"record"`
	CreatedAt    int64            `json:"created_at"`
	TTLSeconds   uint64           `json:"ttl_seconds"`
}

// HintStore persists hints and manages their lifecycle.
// Uses per-target append-only segment files for durability.
// FIX 3.1: Uses metadata-only index at startup — hints are loaded on-demand
// from segment files instead of all at once, reducing memory pressure.
type HintStore struct {
	mu            sync.Mutex
	hints         map[string][]Hint // target_node_id -> hints (loaded into memory)
	diskOnly      map[string]int    // FIX 3.1: target -> count (on disk but not in RAM)
	dir           string
	maxAge        time.Duration
	maxPerTarget  int // max hints per node before eviction
	deliveryBatch int // hints returned per GetHintsBatch/PeekHintsBatch call

	// Peek/Ack delivery: hints are peeked (read without removal) and only
	// removed after the caller confirms successful delivery via AckHintsBatch.
	batchSeq    uint64                   // monotonic token generator
	pendingPeek map[string]*pendingBatch // target -> in-flight peeked batch
}

// pendingBatch tracks a peeked-but-not-yet-acked batch of hints.
type pendingBatch struct {
	token uint64
	count int // number of hints in this batch (first N in the list)
}

// NewHintStore creates a new hint store.
func NewHintStore(dir string, maxAge time.Duration) (*HintStore, error) {
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create hint dir: %w", err)
		}
	}

	hs := &HintStore{
		hints:         make(map[string][]Hint),
		diskOnly:      make(map[string]int),
		dir:           dir,
		maxAge:        maxAge,
		maxPerTarget:  10000,
		deliveryBatch: 500,
		pendingPeek:   make(map[string]*pendingBatch),
	}

	// FIX 3.1: Index existing hints from disk (metadata only, no full load)
	if dir != "" {
		if err := hs.indexFromDisk(); err != nil {
			logger.Warnw("hints: failed to index from disk", "error", err)
		}
	}

	return hs, nil
}

// Store saves a hint for a target node and appends it to the segment file.
func (hs *HintStore) Store(targetNodeID string, record *pb.ObjectRecord, ttl time.Duration) {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	hint := Hint{
		TargetNodeID: targetNodeID,
		Record:       record,
		CreatedAt:    time.Now().UnixMilli(),
		TTLSeconds:   uint64(ttl.Seconds()),
	}

	hs.hints[targetNodeID] = append(hs.hints[targetNodeID], hint)

	// Backpressure: evict oldest hints when cap exceeded (Cassandra pattern)
	if len(hs.hints[targetNodeID]) > hs.maxPerTarget {
		excess := len(hs.hints[targetNodeID]) - hs.maxPerTarget
		hs.hints[targetNodeID] = hs.hints[targetNodeID][excess:]
		logger.Warnw("hints: evicted oldest hints",
			"count", excess, "target", targetNodeID, "cap", hs.maxPerTarget)
	}

	// Append to per-target segment file for durability
	if hs.dir != "" {
		if err := hs.appendToSegment(targetNodeID, hint); err != nil {
			logger.Errorw("hints: append to segment failed", "target", targetNodeID, "error", err)
		}
	}
}

// appendToSegment appends a single hint to a per-target segment file.
func (hs *HintStore) appendToSegment(targetNodeID string, h Hint) error {
	path := filepath.Join(hs.dir, "hints-"+targetNodeID+".seg")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	data, err := json.Marshal(h)
	if err != nil {
		return err
	}
	// Write length-prefixed JSON line (newline-delimited)
	if _, err := fmt.Fprintf(f, "%s\n", data); err != nil {
		return err
	}
	return f.Sync()
}

// GetHintsFor returns all non-expired hints for a target node.
func (hs *HintStore) GetHintsFor(targetNodeID string) []Hint {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	hints := hs.hints[targetNodeID]
	var valid []Hint
	now := time.Now()
	for _, h := range hints {
		age := now.Sub(time.UnixMilli(h.CreatedAt))
		if age < time.Duration(h.TTLSeconds)*time.Second {
			valid = append(valid, h)
		}
	}
	return valid
}

// GetHintsBatch returns up to deliveryBatch non-expired hints for a target.
// Call repeatedly until empty for full delivery. Delivered hints are removed.
// Deprecated: Use PeekHintsBatch + AckHintsBatch for safe delivery.
func (hs *HintStore) GetHintsBatch(targetNodeID string) []Hint {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	hs.lazyLoadLocked(targetNodeID)

	hints := hs.hints[targetNodeID]
	if len(hints) == 0 {
		return nil
	}

	now := time.Now()
	batch := make([]Hint, 0)
	var remaining []Hint
	for _, h := range hints {
		age := now.Sub(time.UnixMilli(h.CreatedAt))
		if age >= time.Duration(h.TTLSeconds)*time.Second {
			continue // expired
		}
		if len(batch) < hs.deliveryBatch {
			batch = append(batch, h)
		} else {
			remaining = append(remaining, h)
		}
	}

	if len(remaining) == 0 {
		delete(hs.hints, targetNodeID)
	} else {
		hs.hints[targetNodeID] = remaining
	}

	return batch
}

// PeekHintsBatch returns up to deliveryBatch non-expired hints WITHOUT removing them.
// Returns a token that must be passed to AckHintsBatch after successful delivery.
// If a previous peek for this target is still pending, it returns the same batch.
func (hs *HintStore) PeekHintsBatch(targetNodeID string) ([]Hint, uint64) {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	// Return existing pending batch if not yet acked
	if pb, ok := hs.pendingPeek[targetNodeID]; ok {
		hints := hs.hints[targetNodeID]
		if pb.count <= len(hints) {
			return hs.filterExpired(hints[:pb.count]), pb.token
		}
		// Stale pending batch (hints were purged); discard it
		delete(hs.pendingPeek, targetNodeID)
	}

	hs.lazyLoadLocked(targetNodeID)

	hints := hs.hints[targetNodeID]
	if len(hints) == 0 {
		return nil, 0
	}

	// Collect up to deliveryBatch non-expired hints from the front
	now := time.Now()
	batch := make([]Hint, 0)
	scanned := 0
	for _, h := range hints {
		scanned++
		age := now.Sub(time.UnixMilli(h.CreatedAt))
		if age >= time.Duration(h.TTLSeconds)*time.Second {
			continue // expired, skip
		}
		batch = append(batch, h)
		if len(batch) >= hs.deliveryBatch {
			break
		}
	}

	if len(batch) == 0 {
		// All hints expired; clean up
		delete(hs.hints, targetNodeID)
		return nil, 0
	}

	hs.batchSeq++
	token := hs.batchSeq
	hs.pendingPeek[targetNodeID] = &pendingBatch{
		token: token,
		count: scanned,
	}

	return batch, token
}

// AckHintsBatch removes hints that were returned by a prior PeekHintsBatch call.
// The token must match the value returned by PeekHintsBatch.
// Returns true if the ack was applied, false if the token is stale/mismatched.
func (hs *HintStore) AckHintsBatch(targetNodeID string, token uint64) bool {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	pb, ok := hs.pendingPeek[targetNodeID]
	if !ok || pb.token != token {
		return false
	}

	hints := hs.hints[targetNodeID]
	if pb.count >= len(hints) {
		delete(hs.hints, targetNodeID)
	} else {
		hs.hints[targetNodeID] = hints[pb.count:]
	}
	delete(hs.pendingPeek, targetNodeID)

	return true
}

// lazyLoadLocked loads hints from disk if they are only indexed (disk-only).
// Must be called while holding hs.mu.
func (hs *HintStore) lazyLoadLocked(targetNodeID string) {
	if count, diskOnly := hs.diskOnly[targetNodeID]; diskOnly && count > 0 {
		path := filepath.Join(hs.dir, "hints-"+targetNodeID+".seg")
		if err := hs.loadSegment(path); err != nil {
			logger.Warnw("hints: lazy load failed", "target", targetNodeID, "error", err)
		}
		delete(hs.diskOnly, targetNodeID)
	}
}

// filterExpired returns only non-expired hints from the given slice.
func (hs *HintStore) filterExpired(hints []Hint) []Hint {
	now := time.Now()
	var valid []Hint
	for _, h := range hints {
		age := now.Sub(time.UnixMilli(h.CreatedAt))
		if age < time.Duration(h.TTLSeconds)*time.Second {
			valid = append(valid, h)
		}
	}
	return valid
}

// ClearHintsFor removes all hints for a target node (after successful delivery).
// Also removes the segment file.
func (hs *HintStore) ClearHintsFor(targetNodeID string) {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	delete(hs.hints, targetNodeID)

	// Remove the segment file
	if hs.dir != "" {
		path := filepath.Join(hs.dir, "hints-"+targetNodeID+".seg")
		_ = os.Remove(path)
	}
}

// PendingTargets returns node IDs that have pending hints.
// FIX 3.1: Includes both in-memory and disk-only indexed targets.
func (hs *HintStore) PendingTargets() []string {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	seen := make(map[string]bool)
	for nid, hints := range hs.hints {
		if len(hints) > 0 {
			seen[nid] = true
		}
	}
	for nid, count := range hs.diskOnly {
		if count > 0 {
			seen[nid] = true
		}
	}

	targets := make([]string, 0, len(seen))
	for nid := range seen {
		targets = append(targets, nid)
	}
	return targets
}

// PurgeExpired removes expired hints.
func (hs *HintStore) PurgeExpired() int {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	now := time.Now()
	purged := 0

	for nid, hints := range hs.hints {
		var valid []Hint
		for _, h := range hints {
			age := now.Sub(time.UnixMilli(h.CreatedAt))
			if age < time.Duration(h.TTLSeconds)*time.Second {
				valid = append(valid, h)
			} else {
				purged++
			}
		}
		if len(valid) == 0 {
			delete(hs.hints, nid)
		} else {
			hs.hints[nid] = valid
		}
	}
	return purged
}

// indexFromDisk indexes hint counts from segment files without loading records.
// FIX 3.1: Only reads line counts, not full hint data, reducing startup memory.
func (hs *HintStore) indexFromDisk() error {
	files, err := filepath.Glob(filepath.Join(hs.dir, "hints-*.seg"))
	if err != nil {
		return err
	}

	for _, path := range files {
		base := filepath.Base(path)
		// Extract target node ID from filename: "hints-<nodeID>.seg"
		if len(base) <= len("hints-.seg") {
			continue
		}
		targetID := base[len("hints-") : len(base)-len(".seg")]

		data, err := os.ReadFile(path)
		if err != nil {
			logger.Warnw("hints: failed to read segment for indexing", "path", path, "error", err)
			continue
		}

		// Count non-empty lines (each line = one hint)
		count := 0
		for _, line := range splitLines(data) {
			if len(line) > 0 {
				count++
			}
		}

		if count > 0 {
			hs.diskOnly[targetID] = count
			logger.Infow("hints: indexed from disk", "target", targetID, "count", count)
		}
	}

	// Fall back to legacy JSON file
	path := filepath.Join(hs.dir, "hints.json")
	data, err := os.ReadFile(path)
	if err == nil {
		var legacy map[string][]Hint
		if json.Unmarshal(data, &legacy) == nil {
			for nid, hints := range legacy {
				hs.hints[nid] = hints // legacy loads fully since it's small
			}
		}
	}

	return nil
}

// loadSegment reads a newline-delimited JSON segment file.
func (hs *HintStore) loadSegment(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	now := time.Now()
	lines := splitLines(data)
	for _, line := range lines {
		if len(line) == 0 {
			continue
		}
		var h Hint
		if err := json.Unmarshal(line, &h); err != nil {
			continue // skip corrupted entries
		}
		// Skip expired hints during load
		age := now.Sub(time.UnixMilli(h.CreatedAt))
		if h.TTLSeconds > 0 && age >= time.Duration(h.TTLSeconds)*time.Second {
			continue
		}
		hs.hints[h.TargetNodeID] = append(hs.hints[h.TargetNodeID], h)
	}
	return nil
}

// splitLines splits data by newline without allocating slices for each line.
func splitLines(data []byte) [][]byte {
	var lines [][]byte
	start := 0
	for i, b := range data {
		if b == '\n' {
			if i > start {
				lines = append(lines, data[start:i])
			}
			start = i + 1
		}
	}
	if start < len(data) {
		lines = append(lines, data[start:])
	}
	return lines
}

// Flush persists all hints to per-target segment files.
// Rewrites segment files to compact delivered/expired hints.
func (hs *HintStore) Flush() error {
	if hs.dir == "" {
		return nil
	}

	hs.mu.Lock()
	// Take a snapshot of current hints
	snapshot := make(map[string][]Hint, len(hs.hints))
	for nid, hints := range hs.hints {
		cp := make([]Hint, len(hints))
		copy(cp, hints)
		snapshot[nid] = cp
	}
	hs.mu.Unlock()

	// Remove old segment files for targets with no remaining hints
	files, err := filepath.Glob(filepath.Join(hs.dir, "hints-*.seg"))
	if err != nil {
		return fmt.Errorf("glob hint segments: %w", err)
	}
	activeTargets := make(map[string]bool, len(snapshot))
	for nid := range snapshot {
		activeTargets["hints-"+nid+".seg"] = true
	}
	for _, path := range files {
		base := filepath.Base(path)
		if !activeTargets[base] {
			_ = os.Remove(path)
		}
	}

	// Rewrite segment files (compaction)
	for nid, hints := range snapshot {
		if len(hints) == 0 {
			continue
		}
		path := filepath.Join(hs.dir, "hints-"+nid+".seg")
		f, err := os.Create(path)
		if err != nil {
			return fmt.Errorf("flush hints for %s: %w", nid, err)
		}
		for _, h := range hints {
			data, err := json.Marshal(h)
			if err != nil {
				_ = f.Close()
				return err
			}
			if _, err := fmt.Fprintf(f, "%s\n", data); err != nil {
				_ = f.Close()
				return fmt.Errorf("write hint for %s: %w", nid, err)
			}
		}
		_ = f.Sync()
		_ = f.Close()
	}

	// Remove legacy JSON file if it exists
	_ = os.Remove(filepath.Join(hs.dir, "hints.json"))
	return nil
}
