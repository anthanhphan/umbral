// Package domain contains the core domain types and command marshaling
// for the Control Plane. This package has NO infrastructure dependencies.
package domain

import (
	"encoding/json"
	"fmt"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"

	"google.golang.org/protobuf/proto"
)

// CommandType identifies the type of mutation applied to the FSM.
type CommandType string

const (
	CmdCreateBucket     CommandType = "create_bucket"
	CmdDropBucket       CommandType = "drop_bucket"
	CmdAlterBucket      CommandType = "alter_bucket"
	CmdJoinNode         CommandType = "join_node"
	CmdDecommissionNode CommandType = "decommission_node"
	CmdMarkRangeReady   CommandType = "mark_range_ready"
	CmdFinalizeMove     CommandType = "finalize_move"
	CmdRemoveNode       CommandType = "remove_node"
)

// CreateBucketData is the payload for CmdCreateBucket.
type CreateBucketData struct {
	Bucket *pb.BucketDefinition `json:"bucket"`
}

// DropBucketData is the payload for CmdDropBucket.
type DropBucketData struct {
	Name string `json:"name"`
}

// AlterBucketData is the payload for CmdAlterBucket.
type AlterBucketData struct {
	Bucket *pb.BucketDefinition `json:"bucket"`
}

// JoinNodeData is the payload for CmdJoinNode.
type JoinNodeData struct {
	Node *pb.NodeDescriptor `json:"node"`
}

// DecommissionNodeData is the payload for CmdDecommissionNode.
type DecommissionNodeData struct {
	NodeID string `json:"node_id"`
}

// MarkRangeReadyData is the payload for CmdMarkRangeReady.
type MarkRangeReadyData struct {
	NodeID  string `json:"node_id"`
	RangeID string `json:"range_id"`
}

// FinalizeMoveData is the payload for CmdFinalizeMove.
type FinalizeMoveData struct {
	RangeID string `json:"range_id"`
}

// RemoveNodeData is the payload for CmdRemoveNode.
type RemoveNodeData struct {
	NodeID string `json:"node_id"`
}

// Command is the Raft log entry payload. It wraps a type tag + JSON data.
// Used only for JSON decode fallback in FSM.Apply().
type Command struct {
	Type CommandType     `json:"type"`
	Data json.RawMessage `json:"data"`
}

// MarshalCommand creates a protobuf-encoded Raft log entry.
// Uses the FSMCommand oneof for type-safe, high-performance serialization.
func MarshalCommand(cmdType CommandType, data interface{}) ([]byte, error) {
	cmd := &pb.FSMCommand{}
	switch cmdType {
	case CmdCreateBucket:
		d := data.(CreateBucketData)
		cmd.Payload = &pb.FSMCommand_CreateBucket{CreateBucket: &pb.CreateBucketCommand{Bucket: d.Bucket}}
	case CmdDropBucket:
		d := data.(DropBucketData)
		cmd.Payload = &pb.FSMCommand_DropBucket{DropBucket: &pb.DropBucketCommand{Name: d.Name}}
	case CmdAlterBucket:
		d := data.(AlterBucketData)
		cmd.Payload = &pb.FSMCommand_AlterBucket{AlterBucket: &pb.AlterBucketCommand{Bucket: d.Bucket}}
	case CmdJoinNode:
		d := data.(JoinNodeData)
		cmd.Payload = &pb.FSMCommand_JoinNode{JoinNode: &pb.JoinNodeCommand{Node: d.Node}}
	case CmdDecommissionNode:
		d := data.(DecommissionNodeData)
		cmd.Payload = &pb.FSMCommand_DecommissionNode{DecommissionNode: &pb.DecommissionNodeCommand{NodeId: d.NodeID}}
	case CmdMarkRangeReady:
		d := data.(MarkRangeReadyData)
		cmd.Payload = &pb.FSMCommand_MarkRangeReady{MarkRangeReady: &pb.MarkRangeReadyCommand{NodeId: d.NodeID, RangeId: d.RangeID}}
	case CmdFinalizeMove:
		d := data.(FinalizeMoveData)
		cmd.Payload = &pb.FSMCommand_FinalizeMove{FinalizeMove: &pb.FinalizeMoveCommand{RangeId: d.RangeID}}
	case CmdRemoveNode:
		d := data.(RemoveNodeData)
		cmd.Payload = &pb.FSMCommand_RemoveNode{RemoveNode: &pb.RemoveNodeCommand{NodeId: d.NodeID}}
	default:
		return nil, fmt.Errorf("unknown command type: %s", cmdType)
	}
	return proto.Marshal(cmd)
}
