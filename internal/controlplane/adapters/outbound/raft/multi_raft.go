// Package raft provides Raft consensus adapters.
// multi_raft.go manages two independent Raft groups for metadata sharding:
// one for Schema (bucket mutations) and one for Topology (node/range mutations).
package raft

import (
	"fmt"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/controlplane/adapters/outbound/state"
)

// MultiRaftConfig holds configuration for both Raft groups.
type MultiRaftConfig struct {
	NodeID    string
	Bootstrap bool

	SchemaBindAddr   string
	SchemaDataDir    string
	TopologyBindAddr string
	TopologyDataDir  string
}

// MultiRaftManager manages two independent Raft groups.
type MultiRaftManager struct {
	schemaRaft   *RaftNode
	topologyRaft *RaftNode
}

// NewMultiRaftManager creates and starts both Raft groups.
func NewMultiRaftManager(cfg MultiRaftConfig) (*MultiRaftManager, error) {
	schemaNode, err := NewRaftNode(Config{
		NodeID:    cfg.NodeID + "-schema",
		BindAddr:  cfg.SchemaBindAddr,
		DataDir:   cfg.SchemaDataDir,
		Bootstrap: cfg.Bootstrap,
	})
	if err != nil {
		return nil, fmt.Errorf("init schema raft: %w", err)
	}
	// Replace the default FSM with a schema-only FSM
	// Note: NewRaftNode already created a full FSM. The SchemaFSM/TopologyFSM
	// approach reuses the existing FSM but each group only receives its own
	// commands via the routed ConsensusAdapter.

	topologyNode, err := NewRaftNode(Config{
		NodeID:    cfg.NodeID + "-topology",
		BindAddr:  cfg.TopologyBindAddr,
		DataDir:   cfg.TopologyDataDir,
		Bootstrap: cfg.Bootstrap,
	})
	if err != nil {
		_ = schemaNode.Shutdown()
		return nil, fmt.Errorf("init topology raft: %w", err)
	}

	return &MultiRaftManager{
		schemaRaft:   schemaNode,
		topologyRaft: topologyNode,
	}, nil
}

// SchemaRaft returns the schema Raft group node.
func (m *MultiRaftManager) SchemaRaft() *RaftNode {
	return m.schemaRaft
}

// TopologyRaft returns the topology Raft group node.
func (m *MultiRaftManager) TopologyRaft() *RaftNode {
	return m.topologyRaft
}

// TopologyFSM returns the topology FSM state.
func (m *MultiRaftManager) TopologyFSM() *state.FSM {
	return m.topologyRaft.FSM()
}

// AddVoter adds a voter to both Raft groups.
// schemaAddr and topologyAddr are the peer's Raft bind addresses for each group.
func (m *MultiRaftManager) AddVoter(nodeID, schemaAddr, topologyAddr string) error {
	if err := m.schemaRaft.AddVoter(nodeID+"-schema", schemaAddr); err != nil {
		return fmt.Errorf("add schema voter %s: %w", nodeID, err)
	}
	if err := m.topologyRaft.AddVoter(nodeID+"-topology", topologyAddr); err != nil {
		return fmt.Errorf("add topology voter %s: %w", nodeID, err)
	}
	return nil
}

// Shutdown gracefully shuts down both Raft groups.
func (m *MultiRaftManager) Shutdown() error {
	var errs []error
	if err := m.schemaRaft.Shutdown(); err != nil {
		errs = append(errs, fmt.Errorf("shutdown schema raft: %w", err))
	}
	if err := m.topologyRaft.Shutdown(); err != nil {
		errs = append(errs, fmt.Errorf("shutdown topology raft: %w", err))
	}
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// MultiRaftMetadataSource provides a unified metadata view from both Raft groups.
// Schema state (buckets) comes from the schema FSM, topology state (nodes, ranges)
// comes from the topology FSM.
type MultiRaftMetadataSource struct {
	schema   *RaftMetadataSource // schema Raft → bucket reads
	topology *RaftMetadataSource // topology Raft → node/range reads
}

// NewMultiRaftMetadataSource creates a metadata source reading from both groups.
func NewMultiRaftMetadataSource(mgr *MultiRaftManager) *MultiRaftMetadataSource {
	return &MultiRaftMetadataSource{
		schema:   NewRaftMetadataSource(mgr.schemaRaft),
		topology: NewRaftMetadataSource(mgr.topologyRaft),
	}
}

// --- Schema reads (from schema Raft) ---

func (m *MultiRaftMetadataSource) GetSchemaVersion() uint64 {
	return m.schema.GetSchemaVersion()
}

func (m *MultiRaftMetadataSource) RefreshSchema() error {
	return m.schema.RefreshSchema()
}

func (m *MultiRaftMetadataSource) GetBucket(name string) (*pb.BucketDefinition, bool) {
	return m.schema.GetBucket(name)
}

func (m *MultiRaftMetadataSource) EnsureBucket(name string) (*pb.BucketDefinition, bool) {
	return m.schema.EnsureBucket(name)
}

func (m *MultiRaftMetadataSource) GetAllBuckets() []*pb.BucketDefinition {
	return m.schema.GetAllBuckets()
}

// --- Topology reads (from topology Raft) ---

func (m *MultiRaftMetadataSource) GetTopologyVersion() uint64 {
	return m.topology.GetTopologyVersion()
}

func (m *MultiRaftMetadataSource) RefreshTopology() error {
	return m.topology.RefreshTopology()
}

func (m *MultiRaftMetadataSource) EnsureTopologyVersion(minVersion uint64) error {
	return m.topology.EnsureTopologyVersion(minVersion)
}

func (m *MultiRaftMetadataSource) GetTopologySnapshot() *pb.TopologySnapshot {
	return m.topology.GetTopologySnapshot()
}

func (m *MultiRaftMetadataSource) GetAddress(nodeID string) (string, bool) {
	return m.topology.GetAddress(nodeID)
}

func (m *MultiRaftMetadataSource) GetRangeEpoch(rangeID string) (uint64, bool) {
	return m.topology.GetRangeEpoch(rangeID)
}

func (m *MultiRaftMetadataSource) IsOwner(rangeID, nodeID string) bool {
	return m.topology.IsOwner(rangeID, nodeID)
}

func (m *MultiRaftMetadataSource) IsAlive(nodeID string) bool {
	return m.topology.IsAlive(nodeID)
}
