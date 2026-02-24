package ports

import (
	"time"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// ConsensusProvider abstracts the underlying consensus algorithm (like Raft).
// It acts as a driven port for mutative operations and consensus state.
type ConsensusProvider interface {
	IsLeader() bool
	LeaderAddr() string

	// Apply proposes a command to the consensus group.
	// Returns the resulting object (e.g. topology/schema version) or an error.
	Apply(data []byte, timeout time.Duration) (interface{}, error)

	// Cluster membership operations
	AddVoter(nodeID, raftAddress string) error
	RemoveVoter(nodeID string) error
	TransferLeadership(targetNodeID, targetAddress string) error

	// GetVoters returns all voters mapping NodeID -> RaftAddress, and the current leader's node ID.
	GetVoters() (voters map[string]string, leaderID string, err error)
}

// StateReader provides read-only access to the replicated configuration state.
type StateReader interface {
	GetTopologyVersion() uint64
	GetTopologySnapshot() *pb.TopologySnapshot

	GetSchemaVersion() uint64
	GetBucket(name string) (*pb.BucketDefinition, bool)
	GetAllBuckets() []*pb.BucketDefinition

	CountActiveNodes() int
}
