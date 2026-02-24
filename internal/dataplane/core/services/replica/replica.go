package replica

import (
	"context"
	"fmt"
	"hash/crc32"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"

	"github.com/anthanhphan/gosdk/logger"
)

// ReplicaError wraps pb.ReplicaError as a Go error for domain-level fencing/validation failures.
type ReplicaError struct {
	PbErr *pb.ReplicaError
}

func (e *ReplicaError) Error() string { return e.PbErr.Message }

// newReplicaError is a helper to create ReplicaErrors concisely.
func newReplicaError(code pb.ReplicaErrorCode, msg string) *ReplicaError {
	return &ReplicaError{PbErr: &pb.ReplicaError{Code: code, Message: msg}}
}

// ReplicaService implements the core business logic of a dataplane replica.
type ReplicaService struct {
	engine   ports.StorageEngine
	nodeID   string
	topology ports.ReplicaTopology
}

// NewReplicaService creates a new core ReplicaService.
func NewReplicaService(eng ports.StorageEngine, nodeID string, topology ports.ReplicaTopology) *ReplicaService {
	return &ReplicaService{engine: eng, nodeID: nodeID, topology: topology}
}

// PutObject writes an object if fencing and validation checks pass.
func (s *ReplicaService) PutObject(ctx context.Context, fence *pb.FenceHeader, record *pb.ObjectRecord) (bool, error) {
	if err := s.checkFence(fence); err != nil {
		return false, err
	}

	// NOTE: We do NOT check IsOwner here. The range plan computes ownership
	// with a default RF (often 1) at JoinNode time, but the coordinator resolves
	// replicas using the bucket's RF (often 3). The topology version fence
	// check above is sufficient to prevent stale writes.

	if len(record.Value) > 0 && record.ValueCrc32 != 0 {
		actual := crc32.ChecksumIEEE(record.Value)
		if actual != record.ValueCrc32 {
			return false, newReplicaError(pb.ReplicaErrorCode_REPLICA_ERROR_CORRUPT,
				fmt.Sprintf("CRC mismatch: expected %d, got %d", record.ValueCrc32, actual))
		}
	}

	return s.engine.Put(record.Key.ObjectKey, record.Value, record.Version, record.ValueHash, record.ValueCrc32, record.IsTombstone)
}

// GetObject retrieves a full object if fencing checks pass.
func (s *ReplicaService) GetObject(ctx context.Context, fence *pb.FenceHeader, key *pb.KeyRef) (*pb.ObjectRecord, bool, error) {
	if err := s.checkFence(fence); err != nil {
		return nil, false, err
	}

	rec, found, err := s.engine.Get(key.ObjectKey)
	if err != nil {
		return nil, false, fmt.Errorf("engine get: %w", err)
	}
	if !found {
		return nil, false, nil
	}

	return &pb.ObjectRecord{
		Key: key, Version: rec.Version, Value: rec.Value,
		ValueCrc32: rec.ValueCRC, ValueHash: rec.ValueHash, IsTombstone: rec.Tombstone,
	}, true, nil
}

// GetDigest retrieves just the object digest if fencing checks pass.
func (s *ReplicaService) GetDigest(ctx context.Context, fence *pb.FenceHeader, key *pb.KeyRef) (*pb.Digest, bool, error) {
	if err := s.checkFence(fence); err != nil {
		return nil, false, err
	}

	rec, found, err := s.engine.Exists(key.ObjectKey)
	if err != nil {
		return nil, false, fmt.Errorf("engine exists: %w", err)
	}
	if !found {
		return nil, false, nil
	}

	return &pb.Digest{
		Version: rec.Version, ValueHash: rec.ValueHash, IsTombstone: rec.Tombstone,
	}, true, nil
}

func (s *ReplicaService) checkFence(fence *pb.FenceHeader) error {
	if fence.TraceId != "" {
		logger.Debugw("replica: fence check",
			"trace_id", fence.TraceId,
			"coordinator", fence.CoordinatorId,
			"topo_ver", fence.TopologyVersion,
			"range", fence.RangeId,
		)
	}

	currentTopo := s.topology.GetTopologyVersion()
	if currentTopo > 1 && fence.TopologyVersion < currentTopo-1 {
		return &ReplicaError{PbErr: &pb.ReplicaError{
			Code: pb.ReplicaErrorCode_REPLICA_ERROR_STALE_TOPOLOGY, Message: "stale topology version",
			CurrentTopologyVersion: currentTopo,
		}}
	}

	if fence.RangeId != "" {
		if epoch, ok := s.topology.GetRangeEpoch(fence.RangeId); ok && fence.RangeEpoch < epoch {
			return &ReplicaError{PbErr: &pb.ReplicaError{
				Code: pb.ReplicaErrorCode_REPLICA_ERROR_STALE_EPOCH, Message: "stale range epoch",
				CurrentTopologyVersion: currentTopo, CurrentRangeEpoch: epoch,
			}}
		}
	}
	return nil
}
