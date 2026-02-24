package repair

import (
	"bytes"
	"testing"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/engine"
	"github.com/anthanhphan/umbral/pkg/hash"
)

// helpers

func makeEngine(t *testing.T) *engine.Engine {
	t.Helper()
	eng, err := engine.NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	return eng
}

func putKey(t *testing.T, eng *engine.Engine, key string, value string, physMs int64) {
	t.Helper()
	v := &pb.Version{Hlc: &pb.HLC{PhysicalMs: physMs, Logical: 0}, WriterId: "w1"}
	applied, err := eng.Put(key, []byte(value), v, []byte(value), 0, false)
	if err != nil {
		t.Fatalf("put %q: %v", key, err)
	}
	if !applied {
		t.Fatalf("put %q: not applied", key)
	}
}

// ---- Bucket Assignment ----

func TestBucketAssignment_Deterministic(t *testing.T) {
	mt := &MerkleTree{
		startTokenExcl: 0,
		endTokenIncl:   1000000,
	}

	token := hash.HashKey("test", "mykey")
	idx1 := mt.bucketIndex(token)
	idx2 := mt.bucketIndex(token)
	if idx1 != idx2 {
		t.Fatalf("same token must map to same bucket: got %d and %d", idx1, idx2)
	}
}

func TestBucketAssignment_InRange(t *testing.T) {
	mt := &MerkleTree{
		startTokenExcl: 0,
		endTokenIncl:   1000000,
	}

	for i := 0; i < 100; i++ {
		token := hash.HashKey("test", string(rune('a'+i)))
		idx := mt.bucketIndex(token)
		if idx < 0 || idx >= constants.MerkleNumBuckets {
			t.Fatalf("bucket index %d out of range [0, %d)", idx, constants.MerkleNumBuckets)
		}
	}
}

// ---- Tree Structure Determinism ----

func TestTreeStructureDeterministic(t *testing.T) {
	// Two engines with the same data must produce the same root hash.
	eng1 := makeEngine(t)
	defer func() { _ = eng1.Close() }()
	eng2 := makeEngine(t)
	defer func() { _ = eng2.Close() }()

	bucket := "test-bucket"
	for _, key := range []string{"key-a", "key-b", "key-c"} {
		putKey(t, eng1, key, "value-"+key, 100)
		putKey(t, eng2, key, "value-"+key, 100)
	}

	tree1, err := BuildMerkleTree(eng1, bucket, 0, ^uint64(0), constants.MerkleTreeDepth)
	if err != nil {
		t.Fatal(err)
	}
	tree2, err := BuildMerkleTree(eng2, bucket, 0, ^uint64(0), constants.MerkleTreeDepth)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(tree1.RootHash(), tree2.RootHash()) {
		t.Fatal("identical data should produce identical root hashes")
	}
}

func TestTreeRootDiffersWhenDataDiffers(t *testing.T) {
	eng1 := makeEngine(t)
	defer func() { _ = eng1.Close() }()
	eng2 := makeEngine(t)
	defer func() { _ = eng2.Close() }()

	bucket := "test-bucket"
	putKey(t, eng1, "key-a", "value-a", 100)
	putKey(t, eng1, "key-b", "value-b", 100)

	putKey(t, eng2, "key-a", "value-a", 100)
	putKey(t, eng2, "key-b", "DIFFERENT", 100)

	tree1, err := BuildMerkleTree(eng1, bucket, 0, ^uint64(0), constants.MerkleTreeDepth)
	if err != nil {
		t.Fatal(err)
	}
	tree2, err := BuildMerkleTree(eng2, bucket, 0, ^uint64(0), constants.MerkleTreeDepth)
	if err != nil {
		t.Fatal(err)
	}

	if bytes.Equal(tree1.RootHash(), tree2.RootHash()) {
		t.Fatal("different data should produce different root hashes")
	}
}

func TestTreeOnlyDivergentBucketsDiffer(t *testing.T) {
	eng1 := makeEngine(t)
	defer func() { _ = eng1.Close() }()
	eng2 := makeEngine(t)
	defer func() { _ = eng2.Close() }()

	bucket := "test-bucket"
	// Shared keys
	for i := 0; i < 20; i++ {
		key := string(rune('a'+i)) + "-shared"
		putKey(t, eng1, key, "val-"+key, 100)
		putKey(t, eng2, key, "val-"+key, 100)
	}
	// One extra key only in eng1
	putKey(t, eng1, "extra-only-engine1", "extra-value", 100)

	tree1, err := BuildMerkleTree(eng1, bucket, 0, ^uint64(0), constants.MerkleTreeDepth)
	if err != nil {
		t.Fatal(err)
	}
	tree2, err := BuildMerkleTree(eng2, bucket, 0, ^uint64(0), constants.MerkleTreeDepth)
	if err != nil {
		t.Fatal(err)
	}

	// Root must differ
	if bytes.Equal(tree1.RootHash(), tree2.RootHash()) {
		t.Fatal("extra key should cause root divergence")
	}

	// But only a small number of leaf buckets should differ
	leafHashes1 := tree1.ChildHashesAtLevel(constants.MerkleTreeDepth)
	leafHashes2 := tree2.ChildHashesAtLevel(constants.MerkleTreeDepth)

	divergent := DivergentBuckets(leafHashes1, leafHashes2)
	if len(divergent) == 0 {
		t.Fatal("should have at least one divergent bucket")
	}
	// The extra key can only be in one bucket.
	if len(divergent) > 1 {
		t.Fatalf("expected exactly 1 divergent bucket, got %d", len(divergent))
	}

	t.Logf("divergent bucket indices: %v (out of %d total)", divergent, constants.MerkleNumBuckets)
}

// ---- ChildHashesAtLevel ----

func TestChildHashesAtLevel(t *testing.T) {
	eng := makeEngine(t)
	defer func() { _ = eng.Close() }()

	putKey(t, eng, "foo", "bar", 100)

	tree, err := BuildMerkleTree(eng, "bucket", 0, ^uint64(0), constants.MerkleTreeDepth)
	if err != nil {
		t.Fatal(err)
	}

	for level := 1; level <= constants.MerkleTreeDepth; level++ {
		hashes := tree.ChildHashesAtLevel(level)
		expected := 1 << level
		if len(hashes) != expected {
			t.Fatalf("level %d: expected %d hashes, got %d", level, expected, len(hashes))
		}
	}
}

// ---- Incremental Invalidation ----

func TestIncrementalInvalidate(t *testing.T) {
	eng := makeEngine(t)
	defer func() { _ = eng.Close() }()

	bucket := "test-bucket"
	putKey(t, eng, "key-1", "val-1", 100)

	tree, err := BuildMerkleTree(eng, bucket, 0, ^uint64(0), constants.MerkleTreeDepth)
	if err != nil {
		t.Fatal(err)
	}

	originalRoot := make([]byte, len(tree.RootHash()))
	copy(originalRoot, tree.RootHash())

	// Manually add an entry and invalidate using proper method
	token := hash.HashKey(bucket, "key-new")
	putKey(t, eng, "key-new", "new-val", 200)

	tree.Invalidate(token)

	tree.Rebuild()

	if bytes.Equal(tree.RootHash(), originalRoot) {
		t.Fatal("root should change after invalidation + rebuild")
	}
}

// ---- MerkleCache ----

func TestMerkleCacheGetOrBuild(t *testing.T) {
	eng := makeEngine(t)
	defer func() { _ = eng.Close() }()

	putKey(t, eng, "key-1", "val-1", 100)

	cache := NewMerkleCache(eng, constants.MerkleCacheTTL)

	tree1, err := cache.GetOrBuild("bucket", "range-100", 0, 100)
	if err != nil {
		t.Fatal(err)
	}

	// Second call should return cached (same pointer)
	tree2, err := cache.GetOrBuild("bucket", "range-100", 0, 100)
	if err != nil {
		t.Fatal(err)
	}

	if tree1 != tree2 {
		t.Fatal("expected same cached tree object on second call")
	}
}

func TestMerkleCacheInvalidate(t *testing.T) {
	eng := makeEngine(t)
	defer func() { _ = eng.Close() }()

	putKey(t, eng, "key-1", "val-1", 100)

	cache := NewMerkleCache(eng, constants.MerkleCacheTTL)

	tree, err := cache.GetOrBuild("bucket", "range-18446744073709551615", 0, ^uint64(0))
	if err != nil {
		t.Fatal(err)
	}

	originalRoot := make([]byte, len(tree.RootHash()))
	copy(originalRoot, tree.RootHash())

	// Simulate a write by putting key in storage
	token := hash.HashKey("bucket", "key-new")
	putKey(t, eng, "key-new", "new-val", 200)

	// Invalidate via cache hook
	cache.NotifyWrite("bucket", token)

	if bytes.Equal(tree.RootHash(), originalRoot) {
		t.Fatal("root should change after NotifyWrite invalidation")
	}
}

// ---- DivergentBuckets ----

func TestDivergentBuckets_AllMatch(t *testing.T) {
	a := [][]byte{[]byte("h1"), []byte("h2"), []byte("h3")}
	b := [][]byte{[]byte("h1"), []byte("h2"), []byte("h3")}

	div := DivergentBuckets(a, b)
	if len(div) != 0 {
		t.Fatalf("expected no divergence, got %v", div)
	}
}

func TestDivergentBuckets_OneDiffers(t *testing.T) {
	a := [][]byte{[]byte("h1"), []byte("h2"), []byte("h3")}
	b := [][]byte{[]byte("h1"), []byte("XX"), []byte("h3")}

	div := DivergentBuckets(a, b)
	if len(div) != 1 || div[0] != 1 {
		t.Fatalf("expected divergence at index 1, got %v", div)
	}
}

func TestDivergentBuckets_DifferentLengths(t *testing.T) {
	a := [][]byte{[]byte("h1"), []byte("h2")}
	b := [][]byte{[]byte("h1"), []byte("h2"), []byte("h3")}

	div := DivergentBuckets(a, b)
	if len(div) != 1 || div[0] != 2 {
		t.Fatalf("expected divergence at extra index 2, got %v", div)
	}
}

// ---- BucketRange ----

func TestBucketRange(t *testing.T) {
	mt := &MerkleTree{
		startTokenExcl: 0,
		endTokenIncl:   25600,
	}

	// First bucket
	s0, e0 := mt.BucketRange(0)
	if s0 != 0 {
		t.Fatalf("bucket 0 start: expected 0, got %d", s0)
	}
	if e0 != 100 {
		t.Fatalf("bucket 0 end: expected 100, got %d", e0)
	}

	// Last bucket should extend exactly to endTokenIncl
	sLast, eLast := mt.BucketRange(constants.MerkleNumBuckets - 1)
	if eLast != 25600 {
		t.Fatalf("last bucket end: expected 25600, got %d", eLast)
	}
	if sLast >= eLast {
		t.Fatalf("last bucket start(%d) >= end(%d)", sLast, eLast)
	}
}
