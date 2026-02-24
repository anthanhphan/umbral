package repair

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/engine"
)

// cacheEntry holds a cached MerkleTree with its expiry.
type cacheEntry struct {
	tree    *MerkleTree
	builtAt time.Time
}

// MerkleCache caches Merkle trees keyed by (bucket, rangeID).
// On writes, individual buckets can be invalidated without a full rebuild.
type MerkleCache struct {
	mu      sync.RWMutex
	entries map[string]*cacheEntry
	ttl     time.Duration
	engine  *engine.Engine
	dir     string
}

// NewMerkleCache creates a new MerkleCache.
func NewMerkleCache(eng *engine.Engine, ttl time.Duration) *MerkleCache {
	if ttl <= 0 {
		ttl = constants.MerkleCacheTTL
	}
	dir := ""
	if eng.DataDir() != "" {
		dir = filepath.Join(eng.DataDir(), "merkle")
		_ = os.MkdirAll(dir, 0755)
	}
	return &MerkleCache{
		entries: make(map[string]*cacheEntry),
		ttl:     ttl,
		engine:  eng,
		dir:     dir,
	}
}

func cacheKey(bucket, rangeID string) string {
	return bucket + "\x00" + rangeID
}

func (mc *MerkleCache) getFilePath(key string) string {
	safeKey := strings.ReplaceAll(key, "\x00", "_")
	return filepath.Join(mc.dir, safeKey+".merkle")
}

func (mc *MerkleCache) loadFromDisk(key, bucket string, start, end uint64) (*MerkleTree, error) {
	if mc.dir == "" {
		return nil, os.ErrNotExist
	}
	path := mc.getFilePath(key)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return DeserializeMerkleTree(mc.engine, bucket, start, end, data)
}

func (mc *MerkleCache) saveToDisk(key string, tree *MerkleTree) error {
	if mc.dir == "" {
		return nil
	}
	path := mc.getFilePath(key)
	data := tree.Serialize()
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0600); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

// GetOrBuild returns a cached tree or builds a new one.
func (mc *MerkleCache) GetOrBuild(bucket, rangeID string, startTokenExcl, endTokenIncl uint64) (*MerkleTree, error) {
	key := cacheKey(bucket, rangeID)

	mc.mu.RLock()
	if entry, ok := mc.entries[key]; ok && time.Since(entry.builtAt) < mc.ttl {
		mc.mu.RUnlock()
		return entry.tree, nil
	}
	mc.mu.RUnlock()

	// Try loading from disk
	if tree, err := mc.loadFromDisk(key, bucket, startTokenExcl, endTokenIncl); err == nil {
		mc.mu.Lock()
		mc.entries[key] = &cacheEntry{
			tree:    tree,
			builtAt: time.Now(),
		}
		mc.mu.Unlock()
		return tree, nil
	}

	// Build fresh tree
	tree, err := BuildMerkleTree(mc.engine, bucket, startTokenExcl, endTokenIncl, constants.MerkleTreeDepth)
	if err != nil {
		return nil, fmt.Errorf("build merkle tree: %w", err)
	}

	_ = mc.saveToDisk(key, tree)

	mc.mu.Lock()
	mc.entries[key] = &cacheEntry{
		tree:    tree,
		builtAt: time.Now(),
	}
	mc.mu.Unlock()

	return tree, nil
}

// InvalidateBucket marks a specific token's bucket as dirty in all cached trees
// for the given storage bucket. The tree is NOT rebuilt immediately — it will be
// rebuilt lazily on next GetOrBuild if expired, or Rebuild can be called explicitly.
func (mc *MerkleCache) InvalidateBucket(bucket string, token uint64) {
	mc.mu.RLock()
	defer mc.mu.RUnlock()

	for k, entry := range mc.entries {
		// Match entries belonging to this storage bucket
		if len(k) > len(bucket) && k[:len(bucket)] == bucket && k[len(bucket)] == '\x00' {
			entry.tree.Invalidate(token)
			entry.tree.Rebuild()
			_ = mc.saveToDisk(k, entry.tree)
		}
	}
}

// NotifyWrite is the write-path hook. Call this after a successful Put to keep
// the Merkle cache incrementally updated.
func (mc *MerkleCache) NotifyWrite(bucket string, token uint64) {
	mc.InvalidateBucket(bucket, token)
}

// Clear evicts all cached trees.
func (mc *MerkleCache) Clear() {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.entries = make(map[string]*cacheEntry)
}
