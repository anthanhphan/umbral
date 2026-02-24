package vlog

import (
	"os"
	"testing"
)

func TestVLog_WriteRead(t *testing.T) {
	dir, err := os.MkdirTemp("", "vlog-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	vl, err := NewVLog(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = vl.Close() }()

	// Write values
	data1 := []byte("hello world this is a test value")
	vp1, err := vl.Write(data1)
	if err != nil {
		t.Fatal(err)
	}

	data2 := []byte("another value stored in the vlog")
	vp2, err := vl.Write(data2)
	if err != nil {
		t.Fatal(err)
	}

	// Read back
	got1, err := vl.Read(vp1)
	if err != nil {
		t.Fatal(err)
	}
	if string(got1) != string(data1) {
		t.Fatalf("got %s, want %s", got1, data1)
	}

	got2, err := vl.Read(vp2)
	if err != nil {
		t.Fatal(err)
	}
	if string(got2) != string(data2) {
		t.Fatalf("got %s, want %s", got2, data2)
	}
}

func TestValuePointer_Marshal(t *testing.T) {
	vp := ValuePointer{FileID: 42, Offset: 1024, Size: 256}
	data := vp.MarshalBinary()
	vp2 := UnmarshalValuePointer(data)

	if vp2.FileID != 42 || vp2.Offset != 1024 || vp2.Size != 256 {
		t.Fatalf("roundtrip failed: got %+v", vp2)
	}
}
