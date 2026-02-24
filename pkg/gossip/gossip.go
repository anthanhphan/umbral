// Package gossip provides gossip-based membership and health dissemination
// using HashiCorp memberlist. It handles liveness detection, health summaries,
// and version hint payloads to trigger CP pulls.
package gossip

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"
	ml "github.com/hashicorp/memberlist"
)

const versionCallbackMinInterval = 500 * time.Millisecond

// GossipMeta is the metadata each node shares via gossip piggyback.
type GossipMeta struct {
	NodeID              string  `json:"node_id"`
	SchemaVersionSeen   uint64  `json:"schema_version_seen"`
	TopologyVersionSeen uint64  `json:"topology_version_seen"`
	LatencyEWMA         float64 `json:"latency_ewma"`
	Overloaded          bool    `json:"overloaded"`
	DiskPressure        bool    `json:"disk_pressure"`
}

// PeerState tracks the gossip-observed state of a peer.
type PeerState struct {
	Name  string
	Addr  string
	Alive bool
	Meta  GossipMeta
}

// VersionCallback is called when a peer advertises a higher version than us.
type VersionCallback func(schemaVer, topoVer uint64)

// HealthCallback is called when a peer's health signals are received.
type HealthCallback func(nodeID string, overloaded, diskPressure bool)

// GossipAgent manages the memberlist gossip layer.
type GossipAgent struct {
	mu            sync.RWMutex
	list          *ml.Memberlist
	meta          GossipMeta
	peers         map[string]*PeerState
	onVersion     VersionCallback
	onHealth      HealthCallback
	lastVersionCB time.Time     // rate limit version callbacks to avoid goroutine storms
	leaveTimeout  time.Duration // graceful leave timeout
}

// Config holds configuration for the gossip agent.
type Config struct {
	NodeID              string
	BindAddr            string
	BindPort            int
	AdvertiseAddr       string
	AdvertisePort       int
	Seeds               []string
	OnVersion           VersionCallback
	OnHealth            HealthCallback
	LeaveTimeoutSeconds int // graceful leave timeout (default 5)

	// Seed join retry configuration.
	// MaxJoinRetries is the number of retry attempts for joining seeds (default 5).
	// JoinRetryBaseInterval is the base interval between retries with exponential
	// backoff applied (default 1s → 1s, 2s, 4s, 8s, 16s).
	MaxJoinRetries        int
	JoinRetryBaseInterval time.Duration
}

// NewGossipAgent creates and starts a gossip agent.
func NewGossipAgent(cfg Config) (*GossipAgent, error) {
	if cfg.LeaveTimeoutSeconds <= 0 {
		panic("gossip: LeaveTimeoutSeconds must be set via config")
	}
	leaveTimeout := time.Duration(cfg.LeaveTimeoutSeconds) * time.Second

	agent := &GossipAgent{
		meta:         GossipMeta{NodeID: cfg.NodeID},
		peers:        make(map[string]*PeerState),
		onVersion:    cfg.OnVersion,
		onHealth:     cfg.OnHealth,
		leaveTimeout: leaveTimeout,
	}

	mlCfg := ml.DefaultLANConfig()
	mlCfg.Name = cfg.NodeID
	mlCfg.BindAddr = cfg.BindAddr
	mlCfg.BindPort = cfg.BindPort
	if cfg.AdvertiseAddr != "" {
		mlCfg.AdvertiseAddr = cfg.AdvertiseAddr
	}
	if cfg.AdvertisePort > 0 {
		mlCfg.AdvertisePort = cfg.AdvertisePort
	}
	mlCfg.Delegate = agent
	mlCfg.Events = agent

	list, err := ml.Create(mlCfg)
	if err != nil {
		return nil, err
	}
	agent.list = list

	if len(cfg.Seeds) > 0 {
		maxRetries := cfg.MaxJoinRetries
		if maxRetries <= 0 {
			maxRetries = 5
		}
		baseInterval := cfg.JoinRetryBaseInterval
		if baseInterval <= 0 {
			baseInterval = 1 * time.Second
		}

		if err := agent.joinWithRetry(cfg.Seeds, maxRetries, baseInterval); err != nil {
			_ = list.Shutdown()
			return nil, fmt.Errorf("gossip: failed to join cluster after %d retries: %w", maxRetries, err)
		}
	}

	return agent, nil
}

// joinWithRetry attempts to join seeds with exponential backoff.
// Returns nil on success, or the last error after all retries are exhausted.
func (g *GossipAgent) joinWithRetry(seeds []string, maxRetries int, baseInterval time.Duration) error {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		_, lastErr = g.list.Join(seeds)
		if lastErr == nil {
			if attempt > 0 {
				logger.Infow("gossip: joined seeds after retry", "attempt", attempt+1)
			}
			return nil
		}

		backoff := baseInterval * (1 << uint(attempt))
		logger.Warnw("gossip: seed join failed, retrying",
			"attempt", attempt+1, "max", maxRetries,
			"next_backoff", backoff, "error", lastErr)
		time.Sleep(backoff)
	}
	return lastErr
}

// UpdateMeta updates the local gossip metadata (called when versions change).
func (g *GossipAgent) UpdateMeta(schemaVer, topoVer uint64) {
	g.mu.Lock()
	g.meta.SchemaVersionSeen = schemaVer
	g.meta.TopologyVersionSeen = topoVer
	g.mu.Unlock()

	// Multicast version update immediately to random peers
	g.multicastVersion(schemaVer, topoVer, g.meta.NodeID)
}

// multicastVersion sends a direct best-effort UDP message to a random subset of peers
// to spread new schema/topology versions quickly without waiting for heartbeat or
// full broadcast queue mechanisms.
func (g *GossipAgent) multicastVersion(schemaVer, topoVer uint64, sourceNode string) {
	if g.list == nil {
		return
	}

	members := g.list.Members()
	if len(members) <= 1 {
		return
	}

	// Payload construction
	g.mu.RLock()
	myNodeID := g.meta.NodeID
	g.mu.RUnlock()

	buf := make([]byte, 1+8+8+len(sourceNode))
	buf[0] = 1
	binary.BigEndian.PutUint64(buf[1:9], schemaVer)
	binary.BigEndian.PutUint64(buf[9:17], topoVer)
	copy(buf[17:], sourceNode)

	// We want to send to up to 3 random peers, excluding self
	fanout := 3
	if len(members)-1 < fanout {
		fanout = len(members) - 1
	}

	// Pick random unique peers in O(1) without allocating and shuffling a huge array
	var targets []*ml.Node
	for i := 0; i < len(members)*2 && len(targets) < fanout; i++ {
		idx := rand.IntN(len(members))
		m := members[idx]

		if m.Name == myNodeID || m.Name == sourceNode {
			continue // skip self and the sender
		}

		// check if already picked
		picked := false
		for _, t := range targets {
			if t.Name == m.Name {
				picked = true
				break
			}
		}

		if !picked {
			targets = append(targets, m)
		}
	}

	for _, m := range targets {
		// Best effort UDP message send
		_ = g.list.SendBestEffort(m, buf)
	}
}

// GetPeers returns a snapshot of all known peers.
func (g *GossipAgent) GetPeers() map[string]*PeerState {
	g.mu.RLock()
	defer g.mu.RUnlock()
	result := make(map[string]*PeerState, len(g.peers))
	for k, v := range g.peers {
		cp := *v
		result[k] = &cp
	}
	return result
}

// IsAlive returns whether a node is considered alive.
func (g *GossipAgent) IsAlive(nodeID string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	p, ok := g.peers[nodeID]
	return ok && p.Alive
}

// Members returns the count of known alive members.
func (g *GossipAgent) Members() int {
	return g.list.NumMembers()
}

// Shutdown gracefully leaves the gossip cluster with a configurable timeout.
func (g *GossipAgent) Shutdown() error {
	if err := g.list.Leave(g.leaveTimeout); err != nil {
		return err
	}
	return g.list.Shutdown()
}

// --- memberlist.Delegate interface ---

func (g *GossipAgent) NodeMeta(limit int) []byte {
	g.mu.RLock()
	defer g.mu.RUnlock()

	// Binary format: version(1) + schemaVer(8) + topoVer(8) + latency(8) + flags(1) = 26 bytes
	const binarySize = 26
	if binarySize > limit {
		return nil
	}

	buf := make([]byte, binarySize)
	buf[0] = 1 // format version
	binary.BigEndian.PutUint64(buf[1:9], g.meta.SchemaVersionSeen)
	binary.BigEndian.PutUint64(buf[9:17], g.meta.TopologyVersionSeen)
	binary.BigEndian.PutUint64(buf[17:25], math.Float64bits(g.meta.LatencyEWMA))
	var flags byte
	if g.meta.Overloaded {
		flags |= 1
	}
	if g.meta.DiskPressure {
		flags |= 2
	}
	buf[25] = flags
	return buf
}

func (g *GossipAgent) NotifyMsg(msg []byte) {
	if len(msg) < 17 || msg[0] != 1 {
		return // ignore unknown message types or malformed messages
	}

	schemaVer := binary.BigEndian.Uint64(msg[1:9])
	topoVer := binary.BigEndian.Uint64(msg[9:17])
	nodeID := string(msg[17:])

	isNewer := false

	g.mu.Lock()
	if schemaVer > g.meta.SchemaVersionSeen {
		g.meta.SchemaVersionSeen = schemaVer
		isNewer = true
	}
	if topoVer > g.meta.TopologyVersionSeen {
		g.meta.TopologyVersionSeen = topoVer
		isNewer = true
	}
	g.mu.Unlock()

	// If we learned about a newer version, trigger the callback
	if isNewer {
		if g.onVersion != nil {
			now := time.Now()
			g.mu.Lock()
			if now.Sub(g.lastVersionCB) >= versionCallbackMinInterval {
				g.lastVersionCB = now
				cb := g.onVersion
				go cb(schemaVer, topoVer)
			}
			g.mu.Unlock()
		}

		// Multicast to further fanout
		g.multicastVersion(schemaVer, topoVer, nodeID)
	}
}

func (g *GossipAgent) GetBroadcasts(overhead, limit int) [][]byte {
	return nil
}

func (g *GossipAgent) LocalState(join bool) []byte { return nil }

func (g *GossipAgent) MergeRemoteState(buf []byte, join bool) {}

// --- memberlist.EventDelegate interface ---

func (g *GossipAgent) NotifyJoin(node *ml.Node) {
	g.updatePeer(node, true)
}

func (g *GossipAgent) NotifyLeave(node *ml.Node) {
	g.updatePeer(node, false)
}

func (g *GossipAgent) NotifyUpdate(node *ml.Node) {
	g.updatePeer(node, true)
}

func (g *GossipAgent) updatePeer(node *ml.Node, alive bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	var meta GossipMeta
	if len(node.Meta) >= 26 && node.Meta[0] == 1 {
		// Binary format v1
		meta.SchemaVersionSeen = binary.BigEndian.Uint64(node.Meta[1:9])
		meta.TopologyVersionSeen = binary.BigEndian.Uint64(node.Meta[9:17])
		meta.LatencyEWMA = math.Float64frombits(binary.BigEndian.Uint64(node.Meta[17:25]))
		flags := node.Meta[25]
		meta.Overloaded = flags&1 != 0
		meta.DiskPressure = flags&2 != 0
		meta.NodeID = node.Name
	} else if len(node.Meta) > 0 {
		// JSON fallback for rolling upgrade compatibility
		_ = json.Unmarshal(node.Meta, &meta)
	}

	g.peers[node.Name] = &PeerState{
		Name:  node.Name,
		Addr:  node.Address(),
		Alive: alive,
		Meta:  meta,
	}

	// Check if peer has higher versions → trigger CP pull (rate limited)
	if alive && g.onVersion != nil {
		if meta.SchemaVersionSeen > g.meta.SchemaVersionSeen ||
			meta.TopologyVersionSeen > g.meta.TopologyVersionSeen {
			now := time.Now()
			if now.Sub(g.lastVersionCB) >= versionCallbackMinInterval {
				// FIX 3.1: Set lastVersionCB BEFORE spawning goroutine
				// (pessimistic rate limiting). This prevents multiple
				// concurrent updatePeer calls from passing the rate-limit
				// gate simultaneously and spawning N goroutines.
				g.lastVersionCB = now
				cb := g.onVersion
				sVer, tVer := meta.SchemaVersionSeen, meta.TopologyVersionSeen
				go cb(sVer, tVer)
			}
		}
	}

	// Feed health scorer with peer health signals
	if alive && g.onHealth != nil {
		go g.onHealth(node.Name, meta.Overloaded, meta.DiskPressure)
	}
}
