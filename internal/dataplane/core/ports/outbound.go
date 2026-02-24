// Package ports defines hexagonal boundaries for the dataplane.
// outbound.go contains driven port interfaces — abstractions used by
// domain services to interact with external systems.
package ports

import (
	"context"
	"time"

	"google.golang.org/grpc"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// ReplicaTopology provides fencing info needed by the ReplicaService.
type ReplicaTopology interface {
	GetTopologyVersion() uint64
	GetRangeEpoch(rangeID string) (uint64, bool)
	IsOwner(rangeID, nodeID string) bool
}

// TopologySnapshotProvider provides topology snapshot for bootstrap/streaming.
type TopologySnapshotProvider interface {
	GetTopologySnapshot() *pb.TopologySnapshot
}

// TopologyRefresher provides on-demand CP state refresh.
// Called when replicas return STALE_TOPOLOGY or EPOCH_MISMATCH.
type TopologyRefresher interface {
	RefreshTopology() error
	EnsureTopologyVersion(minVersion uint64) error
}

// NodeResolver maps node IDs to gRPC addresses.
type NodeResolver interface {
	GetAddress(nodeID string) (string, bool)
}

// ConnProvider resolves gRPC connections to remote nodes.
type ConnProvider interface {
	GetConn(nodeID string) (*grpc.ClientConn, error)
}

// LocalReplica handles PutObject locally without gRPC overhead.
// When the coordinator is also a replica, this avoids a network round-trip.
type LocalReplica interface {
	PutObject(ctx context.Context, req *pb.PutObjectRequest) (*pb.PutObjectResponse, error)
}

// SchemaProvider provides bucket definitions.
type SchemaProvider interface {
	GetBucket(name string) (*pb.BucketDefinition, bool)
	GetAllBuckets() []*pb.BucketDefinition
}

// SchemaRefresher extends SchemaProvider with on-demand refresh.
// When a bucket is not in cache, EnsureBucket pulls from CP.
type SchemaRefresher interface {
	SchemaProvider
	EnsureBucket(name string) (*pb.BucketDefinition, bool)
}

// ReplicaTransport abstracts outbound gRPC calls to replica nodes.
// Implemented by connpool adapter. Used by Coordinator domain service.
type ReplicaTransport interface {
	SendPutObject(ctx context.Context, nodeID string, req *pb.PutObjectRequest) (*pb.PutObjectResponse, error)
	SendGetObject(ctx context.Context, nodeID string, req *pb.GetObjectRequest) (*pb.GetObjectResponse, error)
	SendGetDigest(ctx context.Context, nodeID string, req *pb.GetDigestRequest) (*pb.GetDigestResponse, error)
}

// HealthScorer provides EWMA-based health scoring for replica selection.
// Implemented by services.Scorer. Used by ConnPool (adapter) and Router (service).
type HealthScorer interface {
	RecordLatency(nodeID string, latency time.Duration)
	RecordFailure(nodeID string)
	SortByScore(nodeIDs []string) []string
	IsAlive(nodeID string) bool
}

// StorageRecord represents a stored object with its version metadata.
// Mirror of engine.Record to avoid core services depending on adapter types.
type StorageRecord struct {
	Key       string
	Value     []byte
	Version   *pb.Version
	ValueHash []byte
	ValueCRC  uint32
	Tombstone bool
}

// StorageEngine abstracts the node-local storage engine.
// Implemented by engine.Engine adapter. Used by ReplicaService and ManifestGC.
type StorageEngine interface {
	Put(key string, value []byte, version *pb.Version, valueHash []byte, valueCRC uint32, tombstone bool) (bool, error)
	Get(key string) (*StorageRecord, bool, error)
	Exists(key string) (*StorageRecord, bool, error)
	ScanPrefix(prefix string) ([]StorageRecord, error)
}
