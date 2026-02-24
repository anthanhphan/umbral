package services

import (
	"time"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

type mockConsensusProvider struct {
	isLeader           bool
	leaderAddr         string
	applyFunc          func(data []byte, timeout time.Duration) (interface{}, error)
	addVoterFunc       func(nodeID, raftAddress string) error
	removeVoterFunc    func(nodeID string) error
	transferLeadership func(targetNodeID, targetAddress string) error
	getVotersFunc      func() (map[string]string, string, error)
}

func (m *mockConsensusProvider) IsLeader() bool     { return m.isLeader }
func (m *mockConsensusProvider) LeaderAddr() string { return m.leaderAddr }
func (m *mockConsensusProvider) Apply(data []byte, timeout time.Duration) (interface{}, error) {
	if m.applyFunc != nil {
		return m.applyFunc(data, timeout)
	}
	return nil, nil
}
func (m *mockConsensusProvider) AddVoter(nodeID, raftAddress string) error {
	if m.addVoterFunc != nil {
		return m.addVoterFunc(nodeID, raftAddress)
	}
	return nil
}
func (m *mockConsensusProvider) RemoveVoter(nodeID string) error {
	if m.removeVoterFunc != nil {
		return m.removeVoterFunc(nodeID)
	}
	return nil
}
func (m *mockConsensusProvider) TransferLeadership(targetNodeID, targetAddress string) error {
	if m.transferLeadership != nil {
		return m.transferLeadership(targetNodeID, targetAddress)
	}
	return nil
}
func (m *mockConsensusProvider) GetVoters() (map[string]string, string, error) {
	if m.getVotersFunc != nil {
		return m.getVotersFunc()
	}
	return nil, "", nil
}

type mockStateReader struct {
	getTopologyVersion  func() uint64
	getTopologySnapshot func() *pb.TopologySnapshot
	getSchemaVersion    func() uint64
	getBucket           func(name string) (*pb.BucketDefinition, bool)
	getAllBuckets       func() []*pb.BucketDefinition
	countActiveNodes    func() int
}

func (m *mockStateReader) GetTopologyVersion() uint64 {
	if m.getTopologyVersion != nil {
		return m.getTopologyVersion()
	}
	return 0
}
func (m *mockStateReader) GetTopologySnapshot() *pb.TopologySnapshot {
	if m.getTopologySnapshot != nil {
		return m.getTopologySnapshot()
	}
	return nil
}
func (m *mockStateReader) GetSchemaVersion() uint64 {
	if m.getSchemaVersion != nil {
		return m.getSchemaVersion()
	}
	return 0
}
func (m *mockStateReader) GetBucket(name string) (*pb.BucketDefinition, bool) {
	if m.getBucket != nil {
		return m.getBucket(name)
	}
	return nil, false
}
func (m *mockStateReader) GetAllBuckets() []*pb.BucketDefinition {
	if m.getAllBuckets != nil {
		return m.getAllBuckets()
	}
	return nil
}
func (m *mockStateReader) CountActiveNodes() int {
	if m.countActiveNodes != nil {
		return m.countActiveNodes()
	}
	return 0
}
