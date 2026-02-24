package state

import (
	"encoding/json"
	"fmt"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/controlplane/core/domain"
)

// Re-export domain types for backward compatibility with FSM internals.
type (
	CommandType          = domain.CommandType
	Command              = domain.Command
	CreateBucketData     = domain.CreateBucketData
	DropBucketData       = domain.DropBucketData
	AlterBucketData      = domain.AlterBucketData
	JoinNodeData         = domain.JoinNodeData
	DecommissionNodeData = domain.DecommissionNodeData
	MarkRangeReadyData   = domain.MarkRangeReadyData
	FinalizeMoveData     = domain.FinalizeMoveData
	RemoveNodeData       = domain.RemoveNodeData
)

// Re-export command type constants.
const (
	CmdCreateBucket     = domain.CmdCreateBucket
	CmdDropBucket       = domain.CmdDropBucket
	CmdAlterBucket      = domain.CmdAlterBucket
	CmdJoinNode         = domain.CmdJoinNode
	CmdDecommissionNode = domain.CmdDecommissionNode
	CmdMarkRangeReady   = domain.CmdMarkRangeReady
	CmdFinalizeMove     = domain.CmdFinalizeMove
	CmdRemoveNode       = domain.CmdRemoveNode
)

// MarshalCommand delegates to domain.MarshalCommand.
var MarshalCommand = domain.MarshalCommand

// --- FSM apply handlers for each command type ---

func (f *FSM) applyCreateBucket(data json.RawMessage) interface{} {
	var d CreateBucketData
	if err := json.Unmarshal(data, &d); err != nil {
		return fmt.Errorf("unmarshal create_bucket: %w", err)
	}
	return f.doCreateBucket(d.Bucket)
}

// doCreateBucket is the core logic, called from both JSON and proto paths.
func (f *FSM) doCreateBucket(bucket *pb.BucketDefinition) interface{} {
	if _, exists := f.state.Buckets[bucket.Name]; exists {
		return fmt.Errorf("bucket %q already exists", bucket.Name)
	}

	f.state.Buckets[bucket.Name] = bucket
	f.state.SchemaVersion++
	return f.state.SchemaVersion
}

func (f *FSM) applyDropBucket(data json.RawMessage) interface{} {
	var d DropBucketData
	if err := json.Unmarshal(data, &d); err != nil {
		return fmt.Errorf("unmarshal drop_bucket: %w", err)
	}
	return f.doDropBucket(d.Name)
}

func (f *FSM) doDropBucket(name string) interface{} {
	if _, exists := f.state.Buckets[name]; !exists {
		return f.state.SchemaVersion
	}
	delete(f.state.Buckets, name)
	f.state.SchemaVersion++
	return f.state.SchemaVersion
}

func (f *FSM) applyAlterBucket(data json.RawMessage) interface{} {
	var d AlterBucketData
	if err := json.Unmarshal(data, &d); err != nil {
		return fmt.Errorf("unmarshal alter_bucket: %w", err)
	}
	return f.doAlterBucket(d.Bucket)
}

func (f *FSM) doAlterBucket(bucket *pb.BucketDefinition) interface{} {
	if _, exists := f.state.Buckets[bucket.Name]; !exists {
		return fmt.Errorf("bucket %q not found", bucket.Name)
	}
	f.state.Buckets[bucket.Name] = bucket
	f.state.SchemaVersion++
	return f.state.SchemaVersion
}

func (f *FSM) applyJoinNode(data json.RawMessage) interface{} {
	var d JoinNodeData
	if err := json.Unmarshal(data, &d); err != nil {
		return fmt.Errorf("unmarshal join_node: %w", err)
	}
	return f.doJoinNode(d.Node)
}

func (f *FSM) doJoinNode(node *pb.NodeDescriptor) interface{} {
	if existing, ok := f.state.Nodes[node.NodeId]; ok {
		if existing.State != pb.NodeState_NODE_STATE_LEFT {
			return f.state.TopologyVersion
		}
	}

	// Always set NORMAL — the bootstrap coordinator handles data migration
	// independently. Setting JOINING here is broken on fresh clusters because
	// there are no NORMAL source nodes to stream from, creating a deadlock.
	node.State = pb.NodeState_NODE_STATE_NORMAL

	f.state.Nodes[node.NodeId] = node
	f.recomputeRanges()
	f.state.TopologyVersion++
	return f.state.TopologyVersion
}

func (f *FSM) applyDecommissionNode(data json.RawMessage) interface{} {
	var d DecommissionNodeData
	if err := json.Unmarshal(data, &d); err != nil {
		return fmt.Errorf("unmarshal decommission_node: %w", err)
	}
	return f.doDecommissionNode(d.NodeID)
}

func (f *FSM) doDecommissionNode(nodeID string) interface{} {
	node, ok := f.state.Nodes[nodeID]
	if !ok {
		return fmt.Errorf("node %q not found", nodeID)
	}
	node.State = pb.NodeState_NODE_STATE_LEAVING
	f.recomputeRanges()
	f.state.TopologyVersion++
	return f.state.TopologyVersion
}

func (f *FSM) applyMarkRangeReady(data json.RawMessage) interface{} {
	var d MarkRangeReadyData
	if err := json.Unmarshal(data, &d); err != nil {
		return fmt.Errorf("unmarshal mark_range_ready: %w", err)
	}
	return f.doMarkRangeReady(d.NodeID, d.RangeID)
}

func (f *FSM) doMarkRangeReady(nodeID, rangeID string) interface{} {
	rng, ok := f.state.Ranges[rangeID]
	if !ok {
		return fmt.Errorf("range %q not found", rangeID)
	}
	if rng.State != pb.RangeState_RANGE_STATE_MOVING {
		return fmt.Errorf("range %q is not MOVING", rangeID)
	}
	if f.state.ReadyRanges[rangeID] == nil {
		f.state.ReadyRanges[rangeID] = make(map[string]bool)
	}
	f.state.ReadyRanges[rangeID][nodeID] = true

	allReady := true
	for _, nid := range rng.OwnersNext {
		if !f.state.ReadyRanges[rangeID][nid] {
			allReady = false
			break
		}
	}
	if allReady {
		return f.doFinalizeMove(rangeID)
	}
	return f.state.TopologyVersion
}

func (f *FSM) applyFinalizeMove(data json.RawMessage) interface{} {
	var d FinalizeMoveData
	if err := json.Unmarshal(data, &d); err != nil {
		return fmt.Errorf("unmarshal finalize_move: %w", err)
	}
	return f.doFinalizeMove(d.RangeID)
}

func (f *FSM) applyRemoveNode(data json.RawMessage) interface{} {
	var d RemoveNodeData
	if err := json.Unmarshal(data, &d); err != nil {
		return fmt.Errorf("unmarshal remove_node: %w", err)
	}
	return f.doRemoveNode(d.NodeID)
}

func (f *FSM) doRemoveNode(nodeID string) interface{} {
	if _, ok := f.state.Nodes[nodeID]; !ok {
		return f.state.TopologyVersion
	}
	delete(f.state.Nodes, nodeID)
	f.recomputeRanges()
	f.state.TopologyVersion++
	return f.state.TopologyVersion
}
