package ports

import (
	"context"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// TopologyUseCase handles operations related to the cluster topology mapping.
type TopologyUseCase interface {
	JoinNode(ctx context.Context, nodeID, address string, numTokens uint32) (topologyVersion uint64, err error)
	DecommissionNode(ctx context.Context, nodeID string) (topologyVersion uint64, err error)
	PullTopology(ctx context.Context, sinceVersion uint64) (*pb.PullTopologyResponse, error)
	MarkRangeReady(ctx context.Context, nodeID, rangeID string) (topologyVersion uint64, err error)
}

// SchemaUseCase handles bucket definitions and schemas.
type SchemaUseCase interface {
	CreateBucket(ctx context.Context, name string, replicationFactor uint32, maxFileSize uint64) (schemaVersion uint64, err error)
	DropBucket(ctx context.Context, name string) (schemaVersion uint64, err error)
	AlterBucket(ctx context.Context, name string, maxFileSize uint64) (schemaVersion uint64, err error)
	GetBucket(ctx context.Context, name string) (*pb.GetBucketResponse, error)
	PullSchema(ctx context.Context, sinceVersion uint64) (*pb.PullSchemaResponse, error)
}

// MembershipUseCase handles operations for the Raft consensus group membership.
type MembershipUseCase interface {
	AddVoter(ctx context.Context, nodeID, raftAddress string) error
	RemoveVoter(ctx context.Context, nodeID string) error
	ListVoters(ctx context.Context) (*pb.ListVotersResponse, error)
	TransferLeadership(ctx context.Context, targetNodeID string) error
}
