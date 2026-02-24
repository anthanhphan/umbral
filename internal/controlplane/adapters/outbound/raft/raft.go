package raft

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/anthanhphan/gosdk/logger"
	hraft "github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/anthanhphan/umbral/internal/controlplane/adapters/outbound/state"
)

// Config holds configuration for a Raft node.
type Config struct {
	NodeID    string
	BindAddr  string
	DataDir   string
	Bootstrap bool     // true for the first node in the cluster
	Peers     []string // addresses of existing cluster members
}

// RaftNode wraps a hashicorp/raft instance.
type RaftNode struct {
	raft *hraft.Raft
	fsm  *state.FSM
	cfg  Config
}

// NewRaftNode creates and starts a new Raft node.
func NewRaftNode(cfg Config) (*RaftNode, error) {
	fsm := state.NewFSM()

	raftCfg := hraft.DefaultConfig()
	raftCfg.LocalID = hraft.ServerID(cfg.NodeID)
	raftCfg.SnapshotInterval = 2 * time.Minute
	raftCfg.SnapshotThreshold = 1024

	// Create data directory
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	// Log store and stable store (BoltDB)
	boltPath := filepath.Join(cfg.DataDir, "raft.db")
	boltStore, err := raftboltdb.NewBoltStore(boltPath)
	if err != nil {
		return nil, fmt.Errorf("create bolt store: %w", err)
	}

	// Snapshot store
	snapshotStore, err := hraft.NewFileSnapshotStore(cfg.DataDir, 3, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("create snapshot store: %w", err)
	}

	// TCP transport
	addr, err := net.ResolveTCPAddr("tcp", cfg.BindAddr)
	if err != nil {
		return nil, fmt.Errorf("resolve addr: %w", err)
	}

	transport, err := hraft.NewTCPTransport(cfg.BindAddr, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("create transport: %w", err)
	}

	r, err := hraft.NewRaft(raftCfg, fsm, boltStore, boltStore, snapshotStore, transport)
	if err != nil {
		return nil, fmt.Errorf("create raft: %w", err)
	}

	if cfg.Bootstrap {
		config := hraft.Configuration{
			Servers: []hraft.Server{{
				ID:      hraft.ServerID(cfg.NodeID),
				Address: hraft.ServerAddress(cfg.BindAddr),
			}},
		}
		if f := r.BootstrapCluster(config); f.Error() != nil {
			logger.Warnw("raft: bootstrap error (expected on rejoin)", "error", f.Error())
		}
	}

	return &RaftNode{
		raft: r,
		fsm:  fsm,
		cfg:  cfg,
	}, nil
}

// It blocks until the command is committed or the timeout expires.
func (n *RaftNode) Apply(data []byte, timeout time.Duration) (interface{}, error) {
	future := n.raft.Apply(data, timeout)
	if err := future.Error(); err != nil {
		return nil, err
	}
	return future.Response(), nil
}

// IsLeader returns true if this node is the current Raft leader.
func (n *RaftNode) IsLeader() bool {
	return n.raft.State() == hraft.Leader
}

// LeaderAddr returns the address of the current leader.
func (n *RaftNode) LeaderAddr() string {
	addr, _ := n.raft.LeaderWithID()
	return string(addr)
}

// FSM returns the underlying FSM.
func (n *RaftNode) FSM() *state.FSM {
	return n.fsm
}

// AddVoter adds a new voter to the Raft cluster.
func (n *RaftNode) AddVoter(id, addr string) error {
	future := n.raft.AddVoter(hraft.ServerID(id), hraft.ServerAddress(addr), 0, 10*time.Second)
	return future.Error()
}

// RemoveServer removes a server from the Raft cluster.
func (n *RaftNode) RemoveServer(id string) error {
	future := n.raft.RemoveServer(hraft.ServerID(id), 0, 10*time.Second)
	return future.Error()
}

// Shutdown gracefully shuts down the Raft node.
func (n *RaftNode) Shutdown() error {
	future := n.raft.Shutdown()
	return future.Error()
}

// GetConfiguration returns the current Raft cluster configuration.
func (n *RaftNode) GetConfiguration() (hraft.Configuration, error) {
	future := n.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return hraft.Configuration{}, err
	}
	return future.Configuration(), nil
}

// TransferLeadership transfers leadership to the target node.
// If target is empty, Raft picks the most eligible voter.
func (n *RaftNode) TransferLeadership(targetID, targetAddr string) error {
	if targetID == "" {
		future := n.raft.LeadershipTransfer()
		return future.Error()
	}
	future := n.raft.LeadershipTransferToServer(
		hraft.ServerID(targetID),
		hraft.ServerAddress(targetAddr),
	)
	return future.Error()
}

// NodeID returns this node's ID.
func (n *RaftNode) NodeID() string {
	return n.cfg.NodeID
}

// Barrier issues a barrier request, waiting for all preceding operations
// to be applied to the FSM. This ensures the local FSM is up-to-date
// before performing reads (important for follower nodes).
func (n *RaftNode) Barrier() error {
	future := n.raft.Barrier(10 * time.Second)
	return future.Error()
}
