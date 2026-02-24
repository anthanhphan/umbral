package state

import (
	"sync"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// CPState is the Control Plane state machine. It holds the authoritative
// cluster metadata that is replicated via Raft.
type CPState struct {
	mu sync.RWMutex

	// Schema
	Buckets       map[string]*pb.BucketDefinition `json:"buckets"`
	SchemaVersion uint64                          `json:"schema_version"`

	// Topology
	Nodes           map[string]*pb.NodeDescriptor `json:"nodes"`
	Ranges          map[string]*pb.RangePlan      `json:"ranges"`
	TopologyVersion uint64                        `json:"topology_version"`

	// Track which ranges are ready for finalization during rebalance.
	// Key: range_id, Value: set of node_ids that reported ready.
	ReadyRanges map[string]map[string]bool `json:"ready_ranges"`

	// Cached topology snapshot — invalidated when TopologyVersion changes.
	cachedSnap    *pb.TopologySnapshot `json:"-"`
	cachedSnapVer uint64               `json:"-"`
}

// NewCPState creates a new empty control plane state.
func NewCPState() *CPState {
	return &CPState{
		Buckets:     make(map[string]*pb.BucketDefinition),
		Nodes:       make(map[string]*pb.NodeDescriptor),
		Ranges:      make(map[string]*pb.RangePlan),
		ReadyRanges: make(map[string]map[string]bool),
	}
}

// Mu returns the internal RWMutex for external locking (used by CPStateCache).
func (s *CPState) Mu() *sync.RWMutex {
	return &s.mu
}

// GetBucket returns a bucket definition by name (thread-safe read).
func (s *CPState) GetBucket(name string) (*pb.BucketDefinition, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ks, ok := s.Buckets[name]
	return ks, ok
}

// GetAllBuckets returns all bucket definitions.
func (s *CPState) GetAllBuckets() []*pb.BucketDefinition {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*pb.BucketDefinition, 0, len(s.Buckets))
	for _, ks := range s.Buckets {
		result = append(result, ks)
	}
	return result
}

// GetNode returns a node descriptor by ID (thread-safe read).
func (s *CPState) GetNode(nodeID string) (*pb.NodeDescriptor, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n, ok := s.Nodes[nodeID]
	return n, ok
}

// GetTopologySnapshot returns a topology snapshot for the Router.
// FIX 4.3: Simplified from double-check RLock→Lock pattern to simple Lock.
// This runs once every 5s from the refresh loop — no performance concern.
func (s *CPState) GetTopologySnapshot() *pb.TopologySnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cachedSnap != nil && s.cachedSnapVer == s.TopologyVersion {
		return s.cachedSnap
	}

	snap := s.buildTopologySnapshotLocked()
	s.cachedSnap = snap
	s.cachedSnapVer = s.TopologyVersion
	return snap
}

// buildTopologySnapshotLocked builds a new topology snapshot.
// It must be called with s.mu held for writing.
func (s *CPState) buildTopologySnapshotLocked() *pb.TopologySnapshot {
	nodes := make([]*pb.NodeDescriptor, 0, len(s.Nodes))
	for _, n := range s.Nodes {
		nodes = append(nodes, n)
	}
	ranges := make([]*pb.RangePlan, 0, len(s.Ranges))
	for _, r := range s.Ranges {
		ranges = append(ranges, r)
	}

	return &pb.TopologySnapshot{
		TopologyVersion: s.TopologyVersion,
		Nodes:           nodes,
		Ranges:          ranges,
	}
}

// GetSchemaVersion returns the current schema version.
func (s *CPState) GetSchemaVersion() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.SchemaVersion
}

// GetTopologyVersion returns the current topology version.
func (s *CPState) GetTopologyVersion() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.TopologyVersion
}
