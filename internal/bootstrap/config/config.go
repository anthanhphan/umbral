// Package config provides unified configuration for Umbral nodes.
// A single config file controls whether a node acts as a Raft voter
// (metadata consensus) or a non-voter (data-only, polls metadata).
package config

import (
	"fmt"
	"net"
	"os"
	"strconv"

	"gopkg.in/yaml.v3"
)

// Config is the unified node configuration.
type Config struct {
	Server   ServerConfig   `yaml:"server"`
	Raft     *RaftConfig    `yaml:"raft,omitempty"` // nil → non-voter node
	Metadata MetadataConfig `yaml:"metadata"`       // voter addrs for non-voter nodes
	Gossip   GossipConfig   `yaml:"gossip"`
	Storage  StorageConfig  `yaml:"storage"`
	Hints    HintsConfig    `yaml:"hints"`
	Repair   RepairConfig   `yaml:"repair"`
	Limits   LimitsConfig   `yaml:"limits"`
}

// ServerConfig identifies this node.
type ServerConfig struct {
	NodeID   string `yaml:"node_id"`
	GRPCAddr string `yaml:"grpc_addr"`
	DataDir  string `yaml:"data_dir"`
}

// RaftConfig enables embedded Raft on this node (voter mode).
// If this section is omitted from config, the node runs as a non-voter.
// Multi-Raft: when SchemaRaft/TopologyRaft are set, metadata is sharded
// across two independent Raft groups. Otherwise, a single Raft group is used
// with auto-generated sub-directories.
type RaftConfig struct {
	BindAddr  string `yaml:"bind_addr"`
	Bootstrap bool   `yaml:"bootstrap"`
	DataDir   string `yaml:"data_dir"`

	// Peers lists other voter nodes to auto-add after bootstrap.
	// Only used by the bootstrap node to form the initial cluster.
	Peers []PeerConfig `yaml:"peers,omitempty"`

	// Multi-Raft sharding (optional). If nil, both groups share
	// BindAddr/DataDir with auto-generated sub-directories.
	SchemaRaft   *RaftGroupConfig `yaml:"schema_raft,omitempty"`
	TopologyRaft *RaftGroupConfig `yaml:"topology_raft,omitempty"`
}

// PeerConfig identifies a peer voter node for auto-join.
type PeerConfig struct {
	NodeID   string `yaml:"node_id"`
	RaftAddr string `yaml:"raft_addr"` // Raft bind address of the peer
}

// RaftGroupConfig configures a single Raft group in multi-raft mode.
type RaftGroupConfig struct {
	BindAddr string `yaml:"bind_addr"`
	DataDir  string `yaml:"data_dir"`
}

// MetadataConfig tells non-voter nodes where to find Raft voters.
// Voter nodes also use this to advertise metadata services.
type MetadataConfig struct {
	VoterAddrs   []string `yaml:"voter_addrs"`
	PollInterval int      `yaml:"poll_interval"` // seconds
}

// GossipConfig configures the memberlist gossip agent.
type GossipConfig struct {
	BindAddr            string   `yaml:"bind_addr"`
	Port                int      `yaml:"port"`
	Seeds               []string `yaml:"seeds"`
	LeaveTimeoutSeconds int      `yaml:"leave_timeout_seconds"`
}

// StorageConfig configures the local storage engine.
type StorageConfig struct {
	Dir                   string `yaml:"dir"`
	BlockCacheSizeMB      int    `yaml:"block_cache_size_mb"`      // default 256
	MemtableFlushSizeMB   int    `yaml:"memtable_flush_size_mb"`   // default 64
	CompactionStrategy    string `yaml:"compaction_strategy"`      // "leveled" (default) or "tiered"
	DefaultChunkSizeBytes int    `yaml:"default_chunk_size_bytes"` // default 262144 (256KB)
}

// HintsConfig configures hinted handoff.
type HintsConfig struct {
	TTLHours        int `yaml:"ttl_hours"`
	DeliverySeconds int `yaml:"delivery_seconds"`
}

// RepairConfig configures anti-entropy repair.
type RepairConfig struct {
	IntervalHours int `yaml:"interval_hours"`
}

// LimitsConfig configures request rate limiting and backpressure.
type LimitsConfig struct {
	MaxConcurrentUploads int `yaml:"max_concurrent_uploads"` // default 32
}

// IsVoter returns true if this node participates in Raft consensus.
func (c *Config) IsVoter() bool {
	return c.Raft != nil
}

// Validate checks that required fields are present.
// Critical fields (addresses, directories) must be explicitly set in YAML.
// Only operational tuning parameters have defaults.
func (c *Config) Validate() error {
	if err := c.validateServer(); err != nil {
		return err
	}
	if err := c.validateStorage(); err != nil {
		return err
	}
	if err := c.validateRaft(); err != nil {
		return err
	}
	if err := c.validateGossip(); err != nil {
		return err
	}
	return c.validateOperational()
}

func (c *Config) validateServer() error {
	if c.Server.NodeID == "" {
		return fmt.Errorf("server.node_id is required")
	}
	if c.Server.GRPCAddr == "" {
		return fmt.Errorf("server.grpc_addr is required")
	}
	if c.Server.DataDir == "" {
		return fmt.Errorf("server.data_dir is required")
	}
	return nil
}

func (c *Config) validateStorage() error {
	if c.Storage.Dir == "" {
		return fmt.Errorf("storage.dir is required")
	}
	if c.Storage.DefaultChunkSizeBytes == 0 {
		return fmt.Errorf("storage.default_chunk_size_bytes is required")
	}
	if c.Storage.CompactionStrategy != "" &&
		c.Storage.CompactionStrategy != "leveled" &&
		c.Storage.CompactionStrategy != "tiered" {
		return fmt.Errorf("storage.compaction_strategy must be 'leveled' or 'tiered'")
	}
	return nil
}

func (c *Config) validateRaft() error {
	if c.Raft != nil {
		if c.Raft.BindAddr == "" {
			return fmt.Errorf("raft.bind_addr is required for voter nodes")
		}
		if c.Raft.DataDir == "" {
			return fmt.Errorf("raft.data_dir is required for voter nodes")
		}
		if c.Raft.DataDir == c.Storage.Dir {
			return fmt.Errorf("raft.data_dir must differ from storage.dir to prevent corruption")
		}
	} else {
		if len(c.Metadata.VoterAddrs) == 0 {
			return fmt.Errorf("metadata.voter_addrs is required for non-voter nodes")
		}
	}
	return nil
}

func (c *Config) validateGossip() error {
	if c.Gossip.BindAddr == "" {
		return fmt.Errorf("gossip.bind_addr is required")
	}
	if c.Gossip.Port == 0 {
		return fmt.Errorf("gossip.port is required")
	}
	if len(c.Gossip.Seeds) == 0 {
		return fmt.Errorf("gossip.seeds is required (at least one seed node)")
	}
	if c.Gossip.LeaveTimeoutSeconds == 0 {
		return fmt.Errorf("gossip.leave_timeout_seconds is required")
	}
	return nil
}

func (c *Config) validateOperational() error {
	if c.Hints.TTLHours == 0 {
		return fmt.Errorf("hints.ttl_hours is required")
	}
	if c.Hints.DeliverySeconds == 0 {
		return fmt.Errorf("hints.delivery_seconds is required")
	}
	if c.Repair.IntervalHours == 0 {
		return fmt.Errorf("repair.interval_hours is required")
	}
	if c.Metadata.PollInterval == 0 {
		return fmt.Errorf("metadata.poll_interval is required")
	}
	if c.Limits.MaxConcurrentUploads == 0 {
		return fmt.Errorf("limits.max_concurrent_uploads is required")
	}
	return nil
}

// SchemaRaftConfig returns the effective config for the schema Raft group.
func (c *Config) SchemaRaftConfig() RaftGroupConfig {
	if c.Raft == nil {
		return RaftGroupConfig{}
	}
	if c.Raft.SchemaRaft != nil {
		return *c.Raft.SchemaRaft
	}
	// Auto-derive from single raft config
	return RaftGroupConfig{
		BindAddr: c.Raft.BindAddr,
		DataDir:  c.Raft.DataDir + "/schema",
	}
}

// TopologyRaftConfig returns the effective config for the topology Raft group.
func (c *Config) TopologyRaftConfig() RaftGroupConfig {
	if c.Raft == nil {
		return RaftGroupConfig{}
	}
	if c.Raft.TopologyRaft != nil {
		return *c.Raft.TopologyRaft
	}
	// Auto-derive: use next port for topology bind addr
	return RaftGroupConfig{
		BindAddr: incrementPort(c.Raft.BindAddr),
		DataDir:  c.Raft.DataDir + "/topology",
	}
}

// LoadConfig reads and parses a YAML config file, applying defaults
// for optional tuning parameters only.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	cfg := &Config{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	applyTuningDefaults(cfg)
	return cfg, nil
}

// applyTuningDefaults sets defaults for storage engine internals only.
// These are engine-level knobs not typically exposed in YAML.
func applyTuningDefaults(cfg *Config) {
	if cfg.Storage.BlockCacheSizeMB == 0 {
		cfg.Storage.BlockCacheSizeMB = 256
	}
	if cfg.Storage.MemtableFlushSizeMB == 0 {
		cfg.Storage.MemtableFlushSizeMB = 64
	}
	if cfg.Storage.CompactionStrategy == "" {
		cfg.Storage.CompactionStrategy = "leveled"
	}
}

// incrementPort takes an address like ":9001" or "0.0.0.0:9001" and returns
// the same host with port+1 (e.g., ":9002").
func incrementPort(addr string) string {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return addr
	}
	return net.JoinHostPort(host, strconv.Itoa(port+1))
}
