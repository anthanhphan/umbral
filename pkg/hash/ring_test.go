package hash

import (
	"testing"
)

func makeTestRing() *Ring {
	r := NewRing()
	r.AddNode(NodeInfo{NodeID: "node-1", Tokens: []uint64{100, 400, 700}})
	r.AddNode(NodeInfo{NodeID: "node-2", Tokens: []uint64{200, 500, 800}})
	r.AddNode(NodeInfo{NodeID: "node-3", Tokens: []uint64{300, 600, 900}})
	return r
}

func TestRing_AddRemoveNode(t *testing.T) {
	r := NewRing()
	r.AddNode(NodeInfo{NodeID: "n1", Tokens: []uint64{10, 20, 30}})
	if r.TokenCount() != 3 {
		t.Fatalf("expected 3 tokens, got %d", r.TokenCount())
	}
	r.RemoveNode("n1")
	if r.TokenCount() != 0 {
		t.Fatalf("expected 0 tokens after removal, got %d", r.TokenCount())
	}
}

func TestRing_TokensSorted(t *testing.T) {
	r := makeTestRing()
	for i := 1; i < len(r.tokens); i++ {
		if r.tokens[i].Token <= r.tokens[i-1].Token {
			t.Fatalf("tokens not sorted: %d <= %d at index %d", r.tokens[i].Token, r.tokens[i-1].Token, i)
		}
	}
}

func TestRing_GetPrimaryNode(t *testing.T) {
	r := makeTestRing()

	tests := []struct {
		token    uint64
		wantNode string
	}{
		{50, "node-1"},  // before first token → wraps to first: 100=node-1
		{100, "node-1"}, // exact match
		{150, "node-2"}, // between 100 and 200 → 200=node-2
		{950, "node-1"}, // past last token (900) → wraps to first: 100=node-1
	}

	for _, tt := range tests {
		info, ok := r.GetPrimaryNode(tt.token)
		if !ok {
			t.Fatalf("GetPrimaryNode(%d): not found", tt.token)
		}
		if info.NodeID != tt.wantNode {
			t.Errorf("GetPrimaryNode(%d) = %s, want %s", tt.token, info.NodeID, tt.wantNode)
		}
	}
}

func TestRing_GetReplicasSimple(t *testing.T) {
	r := makeTestRing()

	// Token 150: clockwise → 200(node-2), 300(node-3), 400(node-1)
	replicas := r.GetReplicasSimple(150, 3)
	if len(replicas) != 3 {
		t.Fatalf("expected 3 replicas, got %d: %v", len(replicas), replicas)
	}
	// Should contain all 3 distinct nodes
	seen := map[string]bool{}
	for _, n := range replicas {
		seen[n] = true
	}
	if len(seen) != 3 {
		t.Fatalf("expected 3 distinct nodes, got: %v", replicas)
	}
}

func TestRing_GetReplicasSimple_RFExceedsNodes(t *testing.T) {
	r := makeTestRing()
	replicas := r.GetReplicasSimple(150, 5)
	// Only 3 distinct nodes, should return 3
	if len(replicas) != 3 {
		t.Fatalf("expected 3 replicas (capped by node count), got %d", len(replicas))
	}
}

func TestRing_GetAllRanges(t *testing.T) {
	r := NewRing()
	r.AddNode(NodeInfo{NodeID: "n1", Tokens: []uint64{100, 300}})
	r.AddNode(NodeInfo{NodeID: "n2", Tokens: []uint64{200}})

	ranges := r.GetAllRanges()
	if len(ranges) != 3 {
		t.Fatalf("expected 3 ranges, got %d", len(ranges))
	}

	// Range 0: (300, 100] wraps around, owned by n1
	if ranges[0].StartTokenExclusive != 300 || ranges[0].EndTokenInclusive != 100 {
		t.Errorf("range 0: got (%d, %d], want (300, 100]",
			ranges[0].StartTokenExclusive, ranges[0].EndTokenInclusive)
	}

	// Range 1: (100, 200] owned by n2
	if ranges[1].StartTokenExclusive != 100 || ranges[1].EndTokenInclusive != 200 {
		t.Errorf("range 1: got (%d, %d], want (100, 200]",
			ranges[1].StartTokenExclusive, ranges[1].EndTokenInclusive)
	}
}

func TestRing_FindRangeForToken(t *testing.T) {
	r := makeTestRing()

	ri, ok := r.FindRangeForToken(150)
	if !ok {
		t.Fatal("expected to find range")
	}
	// Token 150 falls in range ending at 200
	if ri.EndTokenInclusive != 200 {
		t.Errorf("expected end token 200, got %d", ri.EndTokenInclusive)
	}
	if ri.PrimaryNode != "node-2" {
		t.Errorf("expected primary node-2, got %s", ri.PrimaryNode)
	}
}

func TestHashKey(t *testing.T) {
	h1 := HashKey("ks1", "key1")
	h2 := HashKey("ks1", "key2")
	h3 := HashKey("ks2", "key1")
	if h1 == h2 {
		t.Error("different keys should hash differently")
	}
	if h1 == h3 {
		t.Error("different buckets should hash differently")
	}
	// Deterministic
	if HashKey("ks1", "key1") != h1 {
		t.Error("hash should be deterministic")
	}
}

func TestRing_WrapAround(t *testing.T) {
	r := NewRing()
	r.AddNode(NodeInfo{NodeID: "n1", Tokens: []uint64{100}})

	// Token > 100 should wrap around to 100
	info, ok := r.GetPrimaryNode(200)
	if !ok || info.NodeID != "n1" {
		t.Fatalf("should wrap around: got %v, %v", info, ok)
	}

	replicas := r.GetReplicasSimple(200, 1)
	if len(replicas) != 1 || replicas[0] != "n1" {
		t.Fatalf("wrap-around replica: %v", replicas)
	}
}
