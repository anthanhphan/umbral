package memtable

import (
	"fmt"
	"testing"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

func TestSkipList_PutGet(t *testing.T) {
	sl := NewSkipList()

	v1 := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100}, WriterId: "w1"}
	sl.Put(Entry{Key: "hello", Value: []byte("world"), Version: v1})

	e, found := sl.Get("hello")
	if !found {
		t.Fatal("key 'hello' not found")
	}
	if string(e.Value) != "world" {
		t.Fatalf("expected 'world', got %s", e.Value)
	}
}

func TestSkipList_VersionConflict(t *testing.T) {
	sl := NewSkipList()

	v2 := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 200}, WriterId: "w1"}
	sl.Put(Entry{Key: "k", Value: []byte("new"), Version: v2})

	v1 := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100}, WriterId: "w1"}
	applied := sl.Put(Entry{Key: "k", Value: []byte("old"), Version: v1})
	if applied {
		t.Fatal("stale write should not be applied")
	}

	e, _ := sl.Get("k")
	if string(e.Value) != "new" {
		t.Fatalf("expected 'new', got %s", e.Value)
	}
}

func TestSkipList_Iterator(t *testing.T) {
	sl := NewSkipList()

	keys := []string{"cherry", "apple", "banana", "date"}
	for _, k := range keys {
		v := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100}, WriterId: "w1"}
		sl.Put(Entry{Key: k, Value: []byte(k), Version: v})
	}

	it := sl.Iterator()
	defer it.Close()

	var got []string
	for it.Valid() {
		got = append(got, it.Entry().Key)
		it.Next()
	}

	// Should be sorted
	expected := []string{"apple", "banana", "cherry", "date"}
	if len(got) != len(expected) {
		t.Fatalf("got %v, want %v", got, expected)
	}
	for i, k := range expected {
		if got[i] != k {
			t.Fatalf("pos %d: got %s, want %s", i, got[i], k)
		}
	}
}

func TestSkipList_Size(t *testing.T) {
	sl := NewSkipList()

	v := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100}, WriterId: "w1"}
	for i := 0; i < 100; i++ {
		sl.Put(Entry{Key: fmt.Sprintf("key-%03d", i), Value: make([]byte, 100), Version: v})
	}

	if sl.Count() != 100 {
		t.Fatalf("expected 100 entries, got %d", sl.Count())
	}
	if sl.Size() <= 0 {
		t.Fatal("size should be positive")
	}
}
