package raft

import (
	"time"
)

// ConsensusAdapter wraps a RaftNode to implement the ConsensusProvider port.
type ConsensusAdapter struct {
	raftNode *RaftNode
}

func NewConsensusAdapter(raftNode *RaftNode) *ConsensusAdapter {
	return &ConsensusAdapter{
		raftNode: raftNode,
	}
}

func (c *ConsensusAdapter) IsLeader() bool {
	return c.raftNode.IsLeader()
}

func (c *ConsensusAdapter) LeaderAddr() string {
	return c.raftNode.LeaderAddr()
}

func (c *ConsensusAdapter) Apply(data []byte, timeout time.Duration) (interface{}, error) {
	return c.raftNode.Apply(data, timeout)
}

func (c *ConsensusAdapter) AddVoter(nodeID, raftAddress string) error {
	return c.raftNode.AddVoter(nodeID, raftAddress)
}

func (c *ConsensusAdapter) RemoveVoter(nodeID string) error {
	return c.raftNode.RemoveServer(nodeID)
}

func (c *ConsensusAdapter) TransferLeadership(targetNodeID, targetAddress string) error {
	return c.raftNode.TransferLeadership(targetNodeID, targetAddress)
}

func (c *ConsensusAdapter) GetVoters() (map[string]string, string, error) {
	cfg, err := c.raftNode.GetConfiguration()
	if err != nil {
		return nil, "", err
	}

	leaderAddr := c.raftNode.LeaderAddr()
	leaderID := ""
	voters := make(map[string]string)

	for _, srv := range cfg.Servers {
		isLeader := string(srv.Address) == leaderAddr
		if isLeader {
			leaderID = string(srv.ID)
		}
		voters[string(srv.ID)] = string(srv.Address)
	}

	return voters, leaderID, nil
}
