package raft

import (
	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// RaftMetadataSource implements metadata.MetadataSource for Raft voter nodes.
// It reads metadata directly from the local FSM state — no network call needed.
type RaftMetadataSource struct {
	raft *RaftNode
}

// NewRaftMetadataSource creates a MetadataSource backed by a local Raft FSM.
func NewRaftMetadataSource(r *RaftNode) *RaftMetadataSource {
	return &RaftMetadataSource{raft: r}
}

// --- Schema ---

func (m *RaftMetadataSource) GetBucket(name string) (*pb.BucketDefinition, bool) {
	return m.raft.FSM().State().GetBucket(name)
}

func (m *RaftMetadataSource) EnsureBucket(name string) (*pb.BucketDefinition, bool) {
	_ = m.raft.Barrier()
	return m.raft.FSM().State().GetBucket(name)
}

func (m *RaftMetadataSource) GetAllBuckets() []*pb.BucketDefinition {
	return m.raft.FSM().State().GetAllBuckets()
}

func (m *RaftMetadataSource) GetSchemaVersion() uint64 {
	return m.raft.FSM().State().GetSchemaVersion()
}

// --- Topology ---

func (m *RaftMetadataSource) GetTopologySnapshot() *pb.TopologySnapshot {
	return m.raft.FSM().State().GetTopologySnapshot()
}

func (m *RaftMetadataSource) GetTopologyVersion() uint64 {
	return m.raft.FSM().State().GetTopologyVersion()
}

func (m *RaftMetadataSource) GetNode(nodeID string) (*pb.NodeDescriptor, bool) {
	return m.raft.FSM().State().GetNode(nodeID)
}

// GetAddress implements ports.NodeResolver.
func (m *RaftMetadataSource) GetAddress(nodeID string) (string, bool) {
	n, ok := m.raft.FSM().State().GetNode(nodeID)
	if !ok {
		return "", false
	}
	return n.Address, true
}

// IsAlive implements hints.LivenessChecker.
func (m *RaftMetadataSource) IsAlive(nodeID string) bool {
	_, ok := m.raft.FSM().State().GetNode(nodeID)
	return ok
}

func (m *RaftMetadataSource) GetRangeEpoch(rangeID string) (uint64, bool) {
	s := m.raft.FSM().State()
	s.Mu().RLock()
	defer s.Mu().RUnlock()
	rng, ok := s.Ranges[rangeID]
	if !ok {
		return 0, false
	}
	return rng.RangeEpoch, true
}

func (m *RaftMetadataSource) IsOwner(rangeID, nodeID string) bool {
	s := m.raft.FSM().State()
	s.Mu().RLock()
	defer s.Mu().RUnlock()
	rng, ok := s.Ranges[rangeID]
	if !ok {
		return false
	}
	for _, oid := range rng.OwnersCurrent {
		if oid == nodeID {
			return true
		}
	}
	for _, oid := range rng.OwnersNext {
		if oid == nodeID {
			return true
		}
	}
	return false
}

// --- Refresh (no-op for voter — FSM always has latest state) ---

func (m *RaftMetadataSource) RefreshTopology() error { return nil }
func (m *RaftMetadataSource) RefreshSchema() error   { return nil }
func (m *RaftMetadataSource) EnsureTopologyVersion(_ uint64) error {
	return nil // Voter always has latest committed version
}

// Raft returns the underlying RaftNode for service registration.
func (m *RaftMetadataSource) Raft() *RaftNode {
	return m.raft
}
