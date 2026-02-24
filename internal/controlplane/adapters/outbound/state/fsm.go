// Package state implements the Control Plane finite state machine (FSM)
// that is applied via Raft consensus. It maintains the authoritative state
// for buckets, nodes, ranges, and their versions.
package state

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// FSM wraps CPState to implement the raft.FSM interface.
type FSM struct {
	state *CPState
}

// NewFSM creates a new FSM wrapping a CPState.
func NewFSM() *FSM {
	return &FSM{state: NewCPState()}
}

// State returns the underlying CPState.
func (f *FSM) State() *CPState {
	return f.state
}

// Apply is called by Raft when a log entry is committed.
// Tries protobuf decode first (new format), falls back to JSON (legacy).
func (f *FSM) Apply(log *raft.Log) interface{} {
	// Try protobuf first (fast path)
	var pbCmd pb.FSMCommand
	if err := proto.Unmarshal(log.Data, &pbCmd); err == nil && pbCmd.Payload != nil {
		f.state.mu.Lock()
		defer f.state.mu.Unlock()
		return f.applyProto(&pbCmd)
	}

	// Fall back to JSON (legacy log entries)
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return fmt.Errorf("unmarshal command: %w", err)
	}

	f.state.mu.Lock()
	defer f.state.mu.Unlock()

	switch cmd.Type {
	case CmdCreateBucket:
		return f.applyCreateBucket(cmd.Data)
	case CmdDropBucket:
		return f.applyDropBucket(cmd.Data)
	case CmdAlterBucket:
		return f.applyAlterBucket(cmd.Data)
	case CmdJoinNode:
		return f.applyJoinNode(cmd.Data)
	case CmdDecommissionNode:
		return f.applyDecommissionNode(cmd.Data)
	case CmdMarkRangeReady:
		return f.applyMarkRangeReady(cmd.Data)
	case CmdFinalizeMove:
		return f.applyFinalizeMove(cmd.Data)
	case CmdRemoveNode:
		return f.applyRemoveNode(cmd.Data)
	default:
		return fmt.Errorf("unknown command type: %s", cmd.Type)
	}
}

// applyProto dispatches a protobuf-encoded command directly to typed handlers,
// bypassing JSON serialization for maximum performance.
// Caller must hold f.state.mu.Lock().
func (f *FSM) applyProto(cmd *pb.FSMCommand) interface{} {
	switch p := cmd.Payload.(type) {
	case *pb.FSMCommand_CreateBucket:
		return f.doCreateBucket(p.CreateBucket.Bucket)
	case *pb.FSMCommand_DropBucket:
		return f.doDropBucket(p.DropBucket.Name)
	case *pb.FSMCommand_AlterBucket:
		return f.doAlterBucket(p.AlterBucket.Bucket)
	case *pb.FSMCommand_JoinNode:
		return f.doJoinNode(p.JoinNode.Node)
	case *pb.FSMCommand_DecommissionNode:
		return f.doDecommissionNode(p.DecommissionNode.NodeId)
	case *pb.FSMCommand_MarkRangeReady:
		return f.doMarkRangeReady(p.MarkRangeReady.NodeId, p.MarkRangeReady.RangeId)
	case *pb.FSMCommand_FinalizeMove:
		return f.doFinalizeMove(p.FinalizeMove.RangeId)
	case *pb.FSMCommand_RemoveNode:
		return f.doRemoveNode(p.RemoveNode.NodeId)
	default:
		return fmt.Errorf("unknown proto command payload type: %T", p)
	}
}

// Snapshot returns a snapshot of the FSM state for Raft.
// Uses protobuf serialization for performance.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.state.mu.RLock()
	defer f.state.mu.RUnlock()

	// Convert ReadyRanges to proto format
	readyRanges := make(map[string]*pb.ReadyRangeSet, len(f.state.ReadyRanges))
	for rangeID, nodeSet := range f.state.ReadyRanges {
		readyRanges[rangeID] = &pb.ReadyRangeSet{NodeIds: nodeSet}
	}

	// Deep-copy maps to avoid sharing pointers with live state
	buckets := make(map[string]*pb.BucketDefinition, len(f.state.Buckets))
	for k, v := range f.state.Buckets {
		buckets[k] = proto.Clone(v).(*pb.BucketDefinition)
	}
	nodes := make(map[string]*pb.NodeDescriptor, len(f.state.Nodes))
	for k, v := range f.state.Nodes {
		nodes[k] = proto.Clone(v).(*pb.NodeDescriptor)
	}
	ranges := make(map[string]*pb.RangePlan, len(f.state.Ranges))
	for k, v := range f.state.Ranges {
		ranges[k] = proto.Clone(v).(*pb.RangePlan)
	}

	snap := &pb.CPStateSnapshot{
		Buckets:         buckets,
		SchemaVersion:   f.state.SchemaVersion,
		Nodes:           nodes,
		Ranges:          ranges,
		TopologyVersion: f.state.TopologyVersion,
		ReadyRanges:     readyRanges,
	}

	data, err := proto.Marshal(snap)
	if err != nil {
		return nil, fmt.Errorf("marshal state snapshot: %w", err)
	}
	return &fsmSnapshot{data: data}, nil
}

// Restore restores the FSM from a snapshot.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer func() { _ = rc.Close() }()

	data, err := io.ReadAll(rc)
	if err != nil {
		return fmt.Errorf("read snapshot: %w", err)
	}

	snap := &pb.CPStateSnapshot{}
	if err := proto.Unmarshal(data, snap); err != nil {
		// Fall back to JSON for backward compatibility with existing snapshots
		newState := NewCPState()
		if jsonErr := json.Unmarshal(data, newState); jsonErr != nil {
			return fmt.Errorf("unmarshal snapshot (tried proto and json): proto=%w, json=%w", err, jsonErr)
		}
		f.state.mu.Lock()
		defer f.state.mu.Unlock()
		f.state.Buckets = newState.Buckets
		f.state.SchemaVersion = newState.SchemaVersion
		f.state.Nodes = newState.Nodes
		f.state.Ranges = newState.Ranges
		f.state.TopologyVersion = newState.TopologyVersion
		f.state.ReadyRanges = newState.ReadyRanges
		return nil
	}

	f.state.mu.Lock()
	defer f.state.mu.Unlock()

	if snap.Buckets != nil {
		f.state.Buckets = snap.Buckets
	} else {
		f.state.Buckets = make(map[string]*pb.BucketDefinition)
	}
	f.state.SchemaVersion = snap.SchemaVersion
	if snap.Nodes != nil {
		f.state.Nodes = snap.Nodes
	} else {
		f.state.Nodes = make(map[string]*pb.NodeDescriptor)
	}
	if snap.Ranges != nil {
		f.state.Ranges = snap.Ranges
	} else {
		f.state.Ranges = make(map[string]*pb.RangePlan)
	}
	f.state.TopologyVersion = snap.TopologyVersion

	// Restore ReadyRanges from snapshot (FIX: previously reset, causing stuck MOVING ranges)
	f.state.ReadyRanges = make(map[string]map[string]bool, len(snap.ReadyRanges))
	for rangeID, rrs := range snap.ReadyRanges {
		if rrs != nil && len(rrs.NodeIds) > 0 {
			f.state.ReadyRanges[rangeID] = rrs.NodeIds
		}
	}
	return nil
}

type fsmSnapshot struct {
	data []byte
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}
