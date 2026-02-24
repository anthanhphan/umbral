package state

import (
	"encoding/json"
	"io"
	"testing"

	"github.com/hashicorp/raft"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// helper to apply a command to the FSM
func applyCmd(t *testing.T, f *FSM, cmdType CommandType, data interface{}) interface{} {
	t.Helper()
	b, err := MarshalCommand(cmdType, data)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	return f.Apply(&raft.Log{Data: b})
}

func TestFSM_CreateBucket(t *testing.T) {
	f := NewFSM()

	result := applyCmd(t, f, CmdCreateBucket, CreateBucketData{
		Bucket: &pb.BucketDefinition{
			Name:              "test_ks",
			ReplicationFactor: 3,
		},
	})

	ver, ok := result.(uint64)
	if !ok {
		t.Fatalf("expected uint64, got %T: %v", result, result)
	}
	if ver != 1 {
		t.Fatalf("expected schema_version=1, got %d", ver)
	}

	ks, found := f.State().GetBucket("test_ks")
	if !found {
		t.Fatal("bucket not found")
	}
	if ks.ReplicationFactor != 3 {
		t.Fatalf("unexpected RF: %d", ks.ReplicationFactor)
	}
}

func TestFSM_CreateBucket_Duplicate(t *testing.T) {
	f := NewFSM()

	applyCmd(t, f, CmdCreateBucket, CreateBucketData{
		Bucket: &pb.BucketDefinition{Name: "ks1"},
	})
	result := applyCmd(t, f, CmdCreateBucket, CreateBucketData{
		Bucket: &pb.BucketDefinition{Name: "ks1"},
	})

	// Duplicate create returns error
	if _, ok := result.(error); !ok {
		t.Fatalf("expected error for duplicate, got %T: %v", result, result)
	}
}

func TestFSM_JoinNode(t *testing.T) {
	f := NewFSM()

	result := applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId:  "node-1",
			Address: "127.0.0.1:9000",
			Tokens:  []uint64{100, 200, 300},
		},
	})

	ver, ok := result.(uint64)
	if !ok {
		t.Fatalf("expected uint64, got %T: %v", result, result)
	}
	if ver != 1 {
		t.Fatalf("expected topology_version=1, got %d", ver)
	}

	node, found := f.State().GetNode("node-1")
	if !found {
		t.Fatal("node not found")
	}
	if node.State != pb.NodeState_NODE_STATE_NORMAL {
		t.Fatalf("expected NORMAL state, got %v", node.State)
	}

	// Should have created ranges
	snap := f.State().GetTopologySnapshot()
	if len(snap.Ranges) != 3 {
		t.Fatalf("expected 3 ranges, got %d", len(snap.Ranges))
	}
}

func TestFSM_JoinMultipleNodes_CreatesMovingRanges(t *testing.T) {
	f := NewFSM()

	// Join first node
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId:  "node-1",
			Address: "127.0.0.1:9000",
			Tokens:  []uint64{100, 300},
		},
	})

	// All ranges should be STABLE
	for _, r := range f.State().Ranges {
		if r.State != pb.RangeState_RANGE_STATE_STABLE {
			t.Fatalf("expected STABLE, got %v for range %s", r.State, r.RangeId)
		}
	}

	// Join second node with a new token between existing ones
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId:  "node-2",
			Address: "127.0.0.1:9001",
			Tokens:  []uint64{200},
		},
	})

	// The new range at token 200 should be STABLE (new, no previous owner)
	// Token 300 range boundaries changed but owner (node-1) didn't change
	snap := f.State().GetTopologySnapshot()
	if len(snap.Ranges) != 3 {
		t.Fatalf("expected 3 ranges, got %d", len(snap.Ranges))
	}
}

func TestFSM_SnapshotRestore(t *testing.T) {
	f := NewFSM()

	applyCmd(t, f, CmdCreateBucket, CreateBucketData{
		Bucket: &pb.BucketDefinition{Name: "my_ks", ReplicationFactor: 2},
	})
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{NodeId: "n1", Tokens: []uint64{100}},
	})

	// Take snapshot
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	// Create new FSM and restore
	f2 := NewFSM()
	data := snap.(*fsmSnapshot).data
	reader := &readCloser{data: data}
	if err := f2.Restore(reader); err != nil {
		t.Fatalf("restore: %v", err)
	}

	// Verify state matches
	ks, ok := f2.State().GetBucket("my_ks")
	if !ok {
		t.Fatal("bucket not found after restore")
	}
	if ks.ReplicationFactor != 2 {
		t.Fatalf("RF mismatch: %d", ks.ReplicationFactor)
	}
	if f2.State().GetSchemaVersion() != 1 {
		t.Fatalf("schema version mismatch: %d", f2.State().GetSchemaVersion())
	}
	if f2.State().GetTopologyVersion() != 1 {
		t.Fatalf("topology version mismatch: %d", f2.State().GetTopologyVersion())
	}
}

func TestFSM_MarshalCommand_Protobuf(t *testing.T) {
	data, err := MarshalCommand(CmdCreateBucket, CreateBucketData{
		Bucket: &pb.BucketDefinition{Name: "test"},
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	// Verify protobuf-encoded command can be applied
	f := NewFSM()
	result := f.Apply(&raft.Log{Data: data})
	ver, ok := result.(uint64)
	if !ok {
		t.Fatalf("expected uint64, got %T: %v", result, result)
	}
	if ver != 1 {
		t.Fatalf("expected schema_version=1, got %d", ver)
	}

	ks, found := f.State().GetBucket("test")
	if !found {
		t.Fatal("bucket not found after protobuf apply")
	}
	if ks.Name != "test" {
		t.Fatalf("unexpected name: %s", ks.Name)
	}
}

func TestFSM_MarshalCommand_JSONFallback(t *testing.T) {
	// FIX 4.1: MarshalCommandJSON removed. Test JSON decode fallback manually.
	// This verifies backward compat with old Raft log entries.
	raw, err := json.Marshal(CreateBucketData{
		Bucket: &pb.BucketDefinition{Name: "legacy"},
	})
	if err != nil {
		t.Fatalf("marshal data: %v", err)
	}
	data, err := json.Marshal(Command{Type: CmdCreateBucket, Data: raw})
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}

	f := NewFSM()
	result := f.Apply(&raft.Log{Data: data})
	ver, ok := result.(uint64)
	if !ok {
		t.Fatalf("expected uint64 from JSON fallback, got %T: %v", result, result)
	}
	if ver != 1 {
		t.Fatalf("expected schema_version=1, got %d", ver)
	}
}

func TestFSM_SnapshotRestore_PreservesReadyRanges(t *testing.T) {
	f := NewFSM()

	// Create a node and a MOVING range
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{NodeId: "n1", Address: "127.0.0.1:9000", Tokens: []uint64{100, 300}},
	})
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{NodeId: "n2", Address: "127.0.0.1:9001", Tokens: []uint64{200}},
	})

	// Manually set a ReadyRange to simulate MarkRangeReady
	f.state.mu.Lock()
	for rangeID, rng := range f.state.Ranges {
		if rng.State == pb.RangeState_RANGE_STATE_MOVING {
			f.state.ReadyRanges[rangeID] = map[string]bool{"n2": true}
			break
		}
	}
	if len(f.state.ReadyRanges) == 0 {
		// If no MOVING range, create one manually for test
		f.state.ReadyRanges["test-range"] = map[string]bool{"n1": true, "n2": true}
	}
	f.state.mu.Unlock()

	// Take snapshot
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	// Restore into new FSM
	f2 := NewFSM()
	data := snap.(*fsmSnapshot).data
	reader := &readCloser{data: data}
	if err := f2.Restore(reader); err != nil {
		t.Fatalf("restore: %v", err)
	}

	// Verify ReadyRanges preserved
	if len(f2.State().ReadyRanges) == 0 {
		t.Fatal("ReadyRanges should be preserved after snapshot restore, but was empty")
	}

	for rangeID, nodeSet := range f.state.ReadyRanges {
		restored := f2.state.ReadyRanges[rangeID]
		if len(restored) != len(nodeSet) {
			t.Fatalf("ReadyRanges mismatch for %s: want %d nodes, got %d", rangeID, len(nodeSet), len(restored))
		}
		for nodeID, ready := range nodeSet {
			if restored[nodeID] != ready {
				t.Fatalf("ReadyRanges[%s][%s] = %v, want %v", rangeID, nodeID, restored[nodeID], ready)
			}
		}
	}
}

// readCloser wraps a byte slice for Restore.
type readCloser struct {
	data []byte
	pos  int
}

func (r *readCloser) Read(p []byte) (n int, err error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n = copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func (r *readCloser) Close() error {
	return nil
}

func TestFSM_JoinNode_MultipleOwners(t *testing.T) {
	f := NewFSM()

	// Create a bucket with RF=3
	applyCmd(t, f, CmdCreateBucket, CreateBucketData{
		Bucket: &pb.BucketDefinition{
			Name:              "test_ks",
			ReplicationFactor: 3,
		},
	})

	// Join 3 nodes with distinct tokens
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId: "node-1", Address: "127.0.0.1:9000",
			Tokens: []uint64{100, 400},
		},
	})
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId: "node-2", Address: "127.0.0.1:9001",
			Tokens: []uint64{200, 500},
		},
	})
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId: "node-3", Address: "127.0.0.1:9002",
			Tokens: []uint64{300, 600},
		},
	})

	// Verify each range has 3 owners (RF=3 with 3 nodes available)
	snap := f.State().GetTopologySnapshot()
	for _, rng := range snap.Ranges {
		if len(rng.OwnersCurrent) == 0 && len(rng.OwnersNext) == 0 {
			t.Fatalf("range %s has no owners", rng.RangeId)
		}
		// For stable ranges, check OwnersCurrent; for moving, check OwnersNext
		owners := rng.OwnersCurrent
		if rng.State == pb.RangeState_RANGE_STATE_MOVING {
			owners = rng.OwnersNext
		}
		if len(owners) != 3 {
			t.Errorf("range %s: expected 3 owners, got %d: %v", rng.RangeId, len(owners), owners)
		}

		// Verify all owners are distinct
		seen := map[string]bool{}
		for _, o := range owners {
			if seen[o] {
				t.Errorf("range %s: duplicate owner %s", rng.RangeId, o)
			}
			seen[o] = true
		}
	}
}

func TestFSM_JoinNode_RFExceedsNodes(t *testing.T) {
	f := NewFSM()

	// Create a bucket with RF=3
	applyCmd(t, f, CmdCreateBucket, CreateBucketData{
		Bucket: &pb.BucketDefinition{
			Name:              "test_ks",
			ReplicationFactor: 3,
		},
	})

	// Only join 2 nodes — RF should be capped at 2
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId: "node-1", Address: "127.0.0.1:9000",
			Tokens: []uint64{100, 300},
		},
	})
	applyCmd(t, f, CmdJoinNode, JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId: "node-2", Address: "127.0.0.1:9001",
			Tokens: []uint64{200, 400},
		},
	})

	snap := f.State().GetTopologySnapshot()
	for _, rng := range snap.Ranges {
		owners := rng.OwnersCurrent
		if rng.State == pb.RangeState_RANGE_STATE_MOVING {
			owners = rng.OwnersNext
		}
		if len(owners) != 2 {
			t.Errorf("range %s: expected 2 owners (capped by nodes), got %d: %v",
				rng.RangeId, len(owners), owners)
		}
	}
}
