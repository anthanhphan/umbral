package hintstore

import (
	"testing"
	"time"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

func makeTestRecord(key string) *pb.ObjectRecord {
	return &pb.ObjectRecord{
		Key:   &pb.KeyRef{ObjectKey: key},
		Value: []byte("data-" + key),
	}
}

func TestPeekAckBasicFlow(t *testing.T) {
	hs, err := NewHintStore("", 1*time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	// Store 3 hints
	hs.Store("node-A", makeTestRecord("k1"), 1*time.Hour)
	hs.Store("node-A", makeTestRecord("k2"), 1*time.Hour)
	hs.Store("node-A", makeTestRecord("k3"), 1*time.Hour)

	// Peek should return all 3 without removing
	batch, token := hs.PeekHintsBatch("node-A")
	if len(batch) != 3 {
		t.Fatalf("expected 3 hints, got %d", len(batch))
	}
	if token == 0 {
		t.Fatal("expected non-zero token")
	}

	// Hints should still be in the store (peek doesn't remove)
	targets := hs.PendingTargets()
	if len(targets) != 1 {
		t.Fatalf("expected 1 pending target, got %d", len(targets))
	}

	// Ack with correct token should remove them
	if !hs.AckHintsBatch("node-A", token) {
		t.Fatal("AckHintsBatch should return true")
	}

	// No more pending targets
	targets = hs.PendingTargets()
	if len(targets) != 0 {
		t.Fatalf("expected 0 pending targets after ack, got %d", len(targets))
	}
}

func TestPeekWithoutAckPreservesHints(t *testing.T) {
	hs, err := NewHintStore("", 1*time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	hs.Store("node-B", makeTestRecord("k1"), 1*time.Hour)
	hs.Store("node-B", makeTestRecord("k2"), 1*time.Hour)

	// Peek but do NOT ack (simulating delivery failure)
	batch1, token1 := hs.PeekHintsBatch("node-B")
	if len(batch1) != 2 {
		t.Fatalf("expected 2 hints, got %d", len(batch1))
	}

	// Second peek should return the SAME batch (pending peek still active)
	batch2, token2 := hs.PeekHintsBatch("node-B")
	if len(batch2) != 2 {
		t.Fatalf("expected 2 hints on re-peek, got %d", len(batch2))
	}
	if token1 != token2 {
		t.Fatalf("expected same token on re-peek, got %d vs %d", token1, token2)
	}

	// Hints still pending
	targets := hs.PendingTargets()
	if len(targets) != 1 {
		t.Fatalf("expected 1 pending target, got %d", len(targets))
	}
}

func TestAckWrongTokenFails(t *testing.T) {
	hs, err := NewHintStore("", 1*time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	hs.Store("node-C", makeTestRecord("k1"), 1*time.Hour)

	_, token := hs.PeekHintsBatch("node-C")

	// Ack with wrong token
	if hs.AckHintsBatch("node-C", token+999) {
		t.Fatal("AckHintsBatch with wrong token should return false")
	}

	// Hints still here
	targets := hs.PendingTargets()
	if len(targets) != 1 {
		t.Fatalf("expected 1 pending target after bad ack, got %d", len(targets))
	}

	// Correct ack still works
	if !hs.AckHintsBatch("node-C", token) {
		t.Fatal("AckHintsBatch with correct token should succeed")
	}
}

func TestPeekPartialBatch(t *testing.T) {
	hs, err := NewHintStore("", 1*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// Override deliveryBatch to 2 for testing
	hs.deliveryBatch = 2

	hs.Store("node-D", makeTestRecord("k1"), 1*time.Hour)
	hs.Store("node-D", makeTestRecord("k2"), 1*time.Hour)
	hs.Store("node-D", makeTestRecord("k3"), 1*time.Hour)

	// First peek: 2 hints
	batch1, token1 := hs.PeekHintsBatch("node-D")
	if len(batch1) != 2 {
		t.Fatalf("expected 2 hints in first batch, got %d", len(batch1))
	}

	// Ack first batch
	hs.AckHintsBatch("node-D", token1)

	// Second peek: remaining 1 hint
	batch2, token2 := hs.PeekHintsBatch("node-D")
	if len(batch2) != 1 {
		t.Fatalf("expected 1 hint in second batch, got %d", len(batch2))
	}

	// Ack second batch
	hs.AckHintsBatch("node-D", token2)

	// No more hints
	batch3, _ := hs.PeekHintsBatch("node-D")
	if len(batch3) != 0 {
		t.Fatalf("expected 0 hints after all acked, got %d", len(batch3))
	}
}
