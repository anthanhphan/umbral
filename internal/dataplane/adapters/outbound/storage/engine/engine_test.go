package engine

import (
	"os"
	"testing"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

func TestEngine_PutGet_InMemory(t *testing.T) {
	e, err := NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	v1 := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100, Logical: 0}, WriterId: "w1"}
	applied, err := e.Put("key1", []byte("value1"), v1, nil, 0, false)
	if err != nil || !applied {
		t.Fatalf("put: applied=%v err=%v", applied, err)
	}

	rec, found, err := e.Get("key1")
	if err != nil || !found {
		t.Fatalf("get: found=%v err=%v", found, err)
	}
	if string(rec.Value) != "value1" {
		t.Fatalf("unexpected value: %s", rec.Value)
	}
}

func TestEngine_Put_VersionConflict(t *testing.T) {
	e, err := NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	v2 := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 200}, WriterId: "w1"}
	_, _ = e.Put("key1", []byte("new"), v2, nil, 0, false)

	// Try to write with older version
	v1 := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100}, WriterId: "w1"}
	applied, err := e.Put("key1", []byte("old"), v1, nil, 0, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if applied {
		t.Fatal("stale write should not be applied")
	}

	// Original value should be preserved
	rec, _, _ := e.Get("key1")
	if string(rec.Value) != "new" {
		t.Fatalf("expected 'new', got %s", rec.Value)
	}
}

func TestEngine_Put_NewerWins(t *testing.T) {
	e, err := NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	v1 := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100}, WriterId: "w1"}
	_, _ = e.Put("key1", []byte("old"), v1, nil, 0, false)

	v2 := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 200}, WriterId: "w1"}
	applied, _ := e.Put("key1", []byte("new"), v2, nil, 0, false)
	if !applied {
		t.Fatal("newer write should be applied")
	}

	rec, _, _ := e.Get("key1")
	if string(rec.Value) != "new" {
		t.Fatalf("expected 'new', got %s", rec.Value)
	}
}

func TestEngine_GetNotFound(t *testing.T) {
	e, err := NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	_, found, err := e.Get("nonexistent")
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Fatal("should not find nonexistent key")
	}
}

func TestEngine_ScanPrefix(t *testing.T) {
	e, err := NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	v := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100}, WriterId: "w1"}
	_, _ = e.Put("c/ks/file1/0", []byte("chunk0"), v, nil, 0, false)
	_, _ = e.Put("c/ks/file1/1", []byte("chunk1"), v, nil, 0, false)
	_, _ = e.Put("m/ks/file1", []byte("manifest"), v, nil, 0, false)
	_, _ = e.Put("c/ks/file2/0", []byte("other"), v, nil, 0, false)

	recs, err := e.ScanPrefix("c/ks/file1/")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("expected 2 records, got %d", len(recs))
	}
}

func TestEngine_WAL_Recovery(t *testing.T) {
	dir, err := os.MkdirTemp("", "umbral-engine-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	// Write data
	e1, err := NewEngine(dir)
	if err != nil {
		t.Fatal(err)
	}

	v := &pb.Version{Hlc: &pb.HLC{PhysicalMs: 100, Logical: 5}, WriterId: "w1"}
	_, _ = e1.Put("key1", []byte("value1"), v, nil, 0, false)
	_, _ = e1.Put("key2", []byte("value2"), v, nil, 0, false)
	_ = e1.Close()

	// Recover
	e2, err := NewEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e2.Close() }()

	if e2.RecordCount() != 2 {
		t.Fatalf("expected 2 records after recovery, got %d", e2.RecordCount())
	}

	rec, found, _ := e2.Get("key1")
	if !found || string(rec.Value) != "value1" {
		t.Fatalf("recovery failed for key1: found=%v", found)
	}
}

func TestEngine_InRange(t *testing.T) {
	tests := []struct {
		token, start, end uint64
		want              bool
	}{
		{150, 100, 200, true},  // normal range
		{100, 100, 200, false}, // exclusive start
		{200, 100, 200, true},  // inclusive end
		{50, 100, 200, false},  // outside
		{50, 200, 100, true},   // wrap-around, within
		{150, 200, 100, false}, // wrap-around, outside
	}

	for _, tt := range tests {
		got := inRange(tt.token, tt.start, tt.end)
		if got != tt.want {
			t.Errorf("inRange(%d, %d, %d) = %v, want %v",
				tt.token, tt.start, tt.end, got, tt.want)
		}
	}
}
