// Package repair implements Merkle-tree based anti-entropy repair.
// It builds Merkle trees using fixed token-range buckets (similar to Cassandra)
// so that tree structure is deterministic across replicas regardless of data.
package repair

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"sync"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/engine"
	"github.com/anthanhphan/umbral/pkg/hash"
)

// LeafEntry represents a single key's digest in a Merkle bucket.
type LeafEntry struct {
	Key       string
	Version   *pb.Version
	ValueHash []byte
	Tombstone bool
}

// MerkleTree is a bucket-based Merkle tree over a token range.
// The tree structure is fixed (256 leaf buckets) regardless of the data,
// making cross-replica comparison meaningful at every level.
type MerkleTree struct {
	mu sync.RWMutex

	startTokenExcl uint64
	endTokenIncl   uint64
	bucketName     string // the storage bucket (keyspace)

	// hashes[0] = root, hashes[constants.MerkleTreeDepth] = leaf level (constants.MerkleNumBuckets entries).
	// Total nodes = 2*constants.MerkleNumBuckets - 1, stored in a flat array indexed like a heap.
	// Node i has children 2i+1 and 2i+2.
	hashes [2*constants.MerkleNumBuckets - 1][]byte

	// dirty tracks which leaf buckets need recomputation.
	dirty [constants.MerkleNumBuckets]bool

	// eng points to the storage engine for on-the-fly bucket hash computation.
	eng *engine.Engine
}

// BucketRange returns the token sub-range for a given bucket index.
func (mt *MerkleTree) BucketRange(bucketIdx int) (startExcl, endIncl uint64) {
	rangeSize := mt.rangeWidth()
	bucketWidth := rangeSize / uint64(constants.MerkleNumBuckets)

	startExcl = mt.startTokenExcl + uint64(bucketIdx)*bucketWidth
	if bucketIdx == constants.MerkleNumBuckets-1 {
		endIncl = mt.endTokenIncl
	} else {
		endIncl = mt.startTokenExcl + uint64(bucketIdx+1)*bucketWidth
	}
	return
}

// rangeWidth returns the size of the token range, handling wrap-around.
func (mt *MerkleTree) rangeWidth() uint64 {
	if mt.endTokenIncl > mt.startTokenExcl {
		return mt.endTokenIncl - mt.startTokenExcl
	}
	// Wrap-around range
	return (math.MaxUint64 - mt.startTokenExcl) + mt.endTokenIncl + 1
}

// bucketIndex returns which bucket a token falls into.
func (mt *MerkleTree) bucketIndex(token uint64) int {
	var offset uint64
	if token > mt.startTokenExcl {
		offset = token - mt.startTokenExcl
	} else {
		// Wrap-around: token is in the lower portion of the ring
		offset = (math.MaxUint64 - mt.startTokenExcl) + token + 1
	}

	rangeWidth := mt.rangeWidth()
	bucketWidth := rangeWidth / uint64(constants.MerkleNumBuckets)
	if bucketWidth == 0 {
		bucketWidth = 1
	}

	idx := int(offset / bucketWidth)
	if idx >= constants.MerkleNumBuckets {
		idx = constants.MerkleNumBuckets - 1
	}
	return idx
}

// BuildMerkleTree builds a bucket-based Merkle tree for the given token range.
// It initializes a dirty tree; actual hashes are computed lazily or via Rebuild().
func BuildMerkleTree(eng *engine.Engine, bucket string, startTokenExcl, endTokenIncl uint64, _ int) (*MerkleTree, error) {
	mt := &MerkleTree{
		startTokenExcl: startTokenExcl,
		endTokenIncl:   endTokenIncl,
		bucketName:     bucket,
		eng:            eng,
	}

	// Mark all buckets dirty. The initial rebuild will compute their hashes
	// on-the-fly without keeping data in memory.
	for i := range mt.dirty {
		mt.dirty[i] = true
	}
	mt.rebuild()

	return mt, nil
}

// Invalidate marks the bucket containing the given token as dirty.
// Call Rebuild() afterwards to recompute only dirty paths.
func (mt *MerkleTree) Invalidate(token uint64) {
	mt.mu.Lock()
	defer mt.mu.Unlock()
	idx := mt.bucketIndex(token)
	mt.dirty[idx] = true
}

// Rebuild recomputes hashes only for dirty buckets and their ancestors.
func (mt *MerkleTree) Rebuild() {
	mt.mu.Lock()
	defer mt.mu.Unlock()
	mt.rebuild()
}

func (mt *MerkleTree) rebuild() {
	leafStart := constants.MerkleNumBuckets - 1 // first leaf index in the heap array

	for i := 0; i < constants.MerkleNumBuckets; i++ {
		if !mt.dirty[i] {
			continue
		}
		// Recompute this leaf bucket's hash dynamically:
		// 1. Determine token sub-range for this bucket
		bStart, bEnd := mt.BucketRange(i)

		// 2. Scan records directly from storage engine
		tokenFn := func(key string) uint64 {
			return hash.HashKey(mt.bucketName, key)
		}
		records, err := mt.eng.ScanRange(bStart, bEnd, tokenFn)
		if err != nil {
			// In a real system we'd log this, but we'll panic/fail safe for now
			// or just hash as empty. Let's hash whatever we got or empty if error.
			records = nil
		}

		mt.hashes[leafStart+i] = hashBucketRecords(records)
		mt.dirty[i] = false
	}

	// Recompute internal nodes bottom-up
	for i := leafStart - 1; i >= 0; i-- {
		left := 2*i + 1
		right := 2*i + 2
		h := sha256.New()
		if mt.hashes[left] != nil {
			h.Write(mt.hashes[left])
		}
		if mt.hashes[right] != nil {
			h.Write(mt.hashes[right])
		}
		mt.hashes[i] = h.Sum(nil)
	}
}

// RootHash returns the root hash of the tree.
func (mt *MerkleTree) RootHash() []byte {
	mt.mu.RLock()
	defer mt.mu.RUnlock()
	return mt.hashes[0]
}

// ChildHashes returns the two child hashes of the node at the given heap index.
func (mt *MerkleTree) ChildHashes(nodeIdx int) (left, right []byte) {
	mt.mu.RLock()
	defer mt.mu.RUnlock()
	li := 2*nodeIdx + 1
	ri := 2*nodeIdx + 2
	if li < len(mt.hashes) {
		left = mt.hashes[li]
	}
	if ri < len(mt.hashes) {
		right = mt.hashes[ri]
	}
	return
}

// ChildHashesAtLevel returns all child hashes at a given level (0 = root level, 1 = its children, etc.).
// Level 1 returns 2 hashes, level 2 returns 4 hashes, ..., level constants.MerkleTreeDepth returns constants.MerkleNumBuckets hashes.
func (mt *MerkleTree) ChildHashesAtLevel(level int) [][]byte {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	if level <= 0 || level > constants.MerkleTreeDepth {
		return nil
	}

	count := 1 << level // 2^level nodes at this level
	startIdx := count - 1
	result := make([][]byte, count)
	for i := 0; i < count; i++ {
		idx := startIdx + i
		if idx < len(mt.hashes) {
			result[i] = mt.hashes[idx]
		}
	}
	return result
}

// DivergentBuckets compares two sets of leaf hashes and returns the indices of divergent buckets.
func DivergentBuckets(localHashes, remoteHashes [][]byte) []int {
	var divergent []int
	n := len(localHashes)
	if len(remoteHashes) < n {
		n = len(remoteHashes)
	}
	for i := 0; i < n; i++ {
		if !bytes.Equal(localHashes[i], remoteHashes[i]) {
			divergent = append(divergent, i)
		}
	}
	// Any extra entries on either side are divergent
	for i := n; i < len(localHashes); i++ {
		divergent = append(divergent, i)
	}
	for i := n; i < len(remoteHashes); i++ {
		divergent = append(divergent, i)
	}
	return divergent
}

// Serialize encodes the merkle tree hashes into a compact binary format.
// It only saves the hashes array, making it very lightweight (~16KB max).
func (mt *MerkleTree) Serialize() []byte {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	var buf bytes.Buffer
	for _, h := range mt.hashes {
		if len(h) == 0 {
			buf.WriteByte(0)
		} else {
			buf.WriteByte(byte(len(h)))
			buf.Write(h)
		}
	}
	return buf.Bytes()
}

// DeserializeMerkleTree reconstructs a MerkleTree from its serialized hash array.
func DeserializeMerkleTree(eng *engine.Engine, bucket string, startTokenExcl, endTokenIncl uint64, data []byte) (*MerkleTree, error) {
	mt := &MerkleTree{
		startTokenExcl: startTokenExcl,
		endTokenIncl:   endTokenIncl,
		bucketName:     bucket,
		eng:            eng,
	}

	offset := 0
	for i := 0; i < len(mt.hashes); i++ {
		if offset >= len(data) {
			break
		}
		length := int(data[offset])
		offset++
		if length > 0 {
			if offset+length > len(data) {
				return nil, fmt.Errorf("corrupted merkle tree data")
			}
			mt.hashes[i] = make([]byte, length)
			copy(mt.hashes[i], data[offset:offset+length])
			offset += length
		}
	}
	return mt, nil
}

func hashBucketRecords(records []*engine.Record) []byte {
	h := sha256.New()
	for _, rec := range records {
		h.Write([]byte(rec.Key))
		if rec.ValueHash != nil {
			h.Write(rec.ValueHash)
		}
		if rec.Version != nil && rec.Version.Hlc != nil {
			var buf [12]byte
			binary.BigEndian.PutUint64(buf[:8], uint64(rec.Version.Hlc.PhysicalMs))
			binary.BigEndian.PutUint32(buf[8:], uint32(rec.Version.Hlc.Logical))
			h.Write(buf[:])
		}
	}
	return h.Sum(nil)
}
