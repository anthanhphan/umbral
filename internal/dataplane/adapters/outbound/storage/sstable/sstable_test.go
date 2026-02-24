package sstable

import (
	"fmt"
	"os"
	"testing"
)

func TestBloomFilter_Basic(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)

	// Add keys
	for i := 0; i < 100; i++ {
		bf.Add([]byte(fmt.Sprintf("key-%d", i)))
	}

	// Should find added keys
	for i := 0; i < 100; i++ {
		if !bf.MayContain([]byte(fmt.Sprintf("key-%d", i))) {
			t.Errorf("key-%d should be found", i)
		}
	}

	// Should NOT find most non-existent keys (allow some false positives)
	falsePositives := 0
	total := 1000
	for i := 1000; i < 1000+total; i++ {
		if bf.MayContain([]byte(fmt.Sprintf("key-%d", i))) {
			falsePositives++
		}
	}

	fpRate := float64(falsePositives) / float64(total)
	if fpRate > 0.05 { // Allow up to 5% (configured for 1%)
		t.Errorf("false positive rate too high: %.2f%%", fpRate*100)
	}
}

func TestBloomFilter_Serialize(t *testing.T) {
	bf := NewBloomFilter(100, 0.01)
	bf.Add([]byte("hello"))
	bf.Add([]byte("world"))

	data := bf.MarshalBinary()
	bf2 := UnmarshalBloomFilter(data)

	if !bf2.MayContain([]byte("hello")) {
		t.Error("deserialized filter should contain 'hello'")
	}
	if !bf2.MayContain([]byte("world")) {
		t.Error("deserialized filter should contain 'world'")
	}
}

func TestSSTable_WriteRead(t *testing.T) {
	dir, err := os.MkdirTemp("", "sst-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	path := dir + "/test.sst"

	// Write SSTable
	w, err := NewWriter(path, 100)
	if err != nil {
		t.Fatal(err)
	}

	entries := []TableEntry{
		{Key: "aaa", Value: []byte("val-a")},
		{Key: "bbb", Value: []byte("val-b")},
		{Key: "ccc", Value: []byte("val-c")},
		{Key: "ddd", Value: []byte("val-d")},
	}

	for _, e := range entries {
		if err := w.Add(e); err != nil {
			t.Fatal(err)
		}
	}

	meta, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}

	if meta.MinKey != "aaa" || meta.MaxKey != "ddd" {
		t.Fatalf("bad meta: min=%s max=%s", meta.MinKey, meta.MaxKey)
	}
	if meta.NumEntries != 4 {
		t.Fatalf("expected 4 entries, got %d", meta.NumEntries)
	}

	// Read SSTable
	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	// Point lookups
	for _, e := range entries {
		found, ok := r.Get(e.Key)
		if !ok {
			t.Fatalf("key %s not found", e.Key)
		}
		if string(found.Value) != string(e.Value) {
			t.Fatalf("key %s: got %s, want %s", e.Key, found.Value, e.Value)
		}
	}

	// Not found
	_, ok := r.Get("zzz")
	if ok {
		t.Fatal("should not find 'zzz'")
	}
}

func TestSSTable_Iterator(t *testing.T) {
	dir, err := os.MkdirTemp("", "sst-iter-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	path := dir + "/test.sst"
	w, err := NewWriter(path, 10)
	if err != nil {
		t.Fatal(err)
	}

	keys := []string{"apple", "banana", "cherry", "date"}
	for _, k := range keys {
		_ = w.Add(TableEntry{Key: k, Value: []byte(k)})
	}
	_, _ = w.Finish()

	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	it := r.NewIterator()
	it.SeekToFirst()

	var got []string
	for it.Valid() {
		got = append(got, it.Entry().Key)
		it.Next()
	}

	if len(got) != len(keys) {
		t.Fatalf("expected %d entries, got %d", len(keys), len(got))
	}
	for i, k := range keys {
		if got[i] != k {
			t.Fatalf("entry[%d]: got %s, want %s", i, got[i], k)
		}
	}
}

func TestMergeIterator(t *testing.T) {
	// Two "sources" with overlapping keys
	src1 := NewMemtableIteratorAdapter([]TableEntry{
		{Key: "a", Value: []byte("a1")},
		{Key: "c", Value: []byte("c1")},
	})
	src2 := NewMemtableIteratorAdapter([]TableEntry{
		{Key: "b", Value: []byte("b2")},
		{Key: "c", Value: []byte("c2")},
		{Key: "d", Value: []byte("d2")},
	})

	mi := NewMergeIterator(src1, src2)

	var keys []string
	for mi.Valid() {
		keys = append(keys, mi.Entry().Key)
		mi.Next()
	}

	// Should get a, b, c (from src1, newer), d
	expected := []string{"a", "b", "c", "d"}
	if len(keys) != len(expected) {
		t.Fatalf("got %v, want %v", keys, expected)
	}
	for i, k := range expected {
		if keys[i] != k {
			t.Fatalf("pos %d: got %s, want %s", i, keys[i], k)
		}
	}
}
