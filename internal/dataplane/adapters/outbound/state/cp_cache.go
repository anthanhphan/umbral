// Package state provides CPStateCache, a smart CP state client
// for data-plane nodes. It combines:
//   - Background polling (soft signal, like gossip)
//   - On-demand refresh (hard signal, for cache miss / stale topology)
//   - Disk persistence (survives cold restart without CP call)
//   - Connection failover (reconnects on error)
package state

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anthanhphan/gosdk/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	cpstate "github.com/anthanhphan/umbral/internal/controlplane/adapters/outbound/state"
)

// CPStateCache is a CPState that syncs from CP voter nodes via gRPC.
// It supports both background polling and on-demand hard refresh.
//
// Used by DP nodes that don't participate in Raft consensus.
type CPStateCache struct {
	*cpstate.CPState

	voterAddrs []string
	interval   time.Duration
	cachePath  string // disk cache for cold start
	stopCh     chan struct{}
	wg         sync.WaitGroup

	connMu sync.Mutex
	conn   *grpc.ClientConn

	// Coalesce concurrent refresh requests
	refreshMu   sync.Mutex
	refreshing  bool
	refreshDone chan struct{}

	// CP availability tracking
	cpAvailable atomic.Bool
}

// NewCPStateCache creates a CP state cache that polls voter nodes.
func NewCPStateCache(voterAddrs []string, pollInterval time.Duration, dataDir string) *CPStateCache {
	if pollInterval <= 0 {
		panic("CPStateCache: pollInterval must be set via config (metadata.poll_interval)")
	}

	cachePath := ""
	if dataDir != "" {
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			logger.Warnw("cp-cache: create data dir failed", "error", err)
		}
		cachePath = filepath.Join(dataDir, "cp_cache.json")
	}

	cache := &CPStateCache{
		CPState:    cpstate.NewCPState(),
		voterAddrs: voterAddrs,
		interval:   pollInterval,
		cachePath:  cachePath,
		stopCh:     make(chan struct{}),
	}
	cache.cpAvailable.Store(true) // optimistic default

	// Try to load from disk (cold start)
	if cachePath != "" {
		if err := cache.loadFromDisk(); err != nil {
			logger.Infow("cp-cache: no disk cache", "error", err)
		} else {
			logger.Infow("cp-cache: loaded from disk",
				"schema_v", cache.CPState.SchemaVersion,
				"topo_v", cache.CPState.TopologyVersion)
		}
	}

	return cache
}

// IsCPAvailable reports whether the CP voters are currently reachable.
func (c *CPStateCache) IsCPAvailable() bool {
	return c.cpAvailable.Load()
}

// Start begins the background polling loop.
func (c *CPStateCache) Start() {
	c.wg.Add(1)
	go c.pollLoop()
}

// Stop shuts down the poller and persists state to disk.
func (c *CPStateCache) Stop() {
	close(c.stopCh)
	c.wg.Wait()

	c.saveToDisk()

	c.connMu.Lock()
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.connMu.Unlock()
}

// -----------------------------------------------------------------------
// Hard Refresh Triggers (synchronous, on hot path)
// -----------------------------------------------------------------------

// EnsureBucket returns the bucket definition, fetching from CP if not cached.
// On cache miss, a full schema pull (SinceSchemaVersion: 0) is performed to
// handle the case where the bucket was created at the same schema version that
// the background poll already cached (incremental pull would miss it).
func (c *CPStateCache) EnsureBucket(name string) (*pb.BucketDefinition, bool) {
	if ks, ok := c.CPState.GetBucket(name); ok {
		return ks, true
	}

	logger.Infow("cp-cache: bucket cache miss, pulling from CP", "bucket", name)
	_ = c.fullSchemaRefresh()

	return c.CPState.GetBucket(name)
}

// fullSchemaRefresh pulls the complete schema from CP (SinceSchemaVersion: 0).
// Used by EnsureBucket on cache miss to avoid incremental version matching issues.
// Tries each voter address on failure for connection failover.
func (c *CPStateCache) fullSchemaRefresh() error {
	// Try cached connection first
	conn, err := c.GetConn()
	if err == nil {
		if err := c.pullSchemaFrom(conn); err == nil {
			return nil
		}
		c.resetConn()
	}

	// Failover: try each voter address directly
	for _, addr := range c.voterAddrs {
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			continue
		}
		if err := c.pullSchemaFrom(conn); err == nil {
			_ = conn.Close()
			return nil
		}
		_ = conn.Close()
	}
	return fmt.Errorf("fullSchemaRefresh: all %d voters failed", len(c.voterAddrs))
}

// pullSchemaFrom pulls the complete schema from a specific connection.
func (c *CPStateCache) pullSchemaFrom(conn *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client := pb.NewSchemaServiceClient(conn)
	resp, err := client.PullSchema(ctx, &pb.PullSchemaRequest{
		SinceSchemaVersion: 0,
	})
	if err != nil {
		return err
	}

	c.CPState.Mu().Lock()
	for _, ks := range resp.Buckets {
		c.CPState.Buckets[ks.Name] = ks
	}
	if resp.SchemaVersion > c.CPState.SchemaVersion {
		c.CPState.SchemaVersion = resp.SchemaVersion
	}
	c.CPState.Mu().Unlock()

	c.saveToDisk()
	return nil
}

// RefreshTopology synchronously pulls the latest topology from CP.
func (c *CPStateCache) RefreshTopology() error {
	logger.Info("cp-cache: hard topology refresh (stale signal)")
	return c.refreshTopologySync()
}

// RefreshSchema synchronously pulls the latest schema from CP.
func (c *CPStateCache) RefreshSchema() error {
	logger.Info("cp-cache: hard schema refresh")
	return c.refreshSchemaSync()
}

// EnsureTopologyVersion ensures local topology is at least minVersion.
func (c *CPStateCache) EnsureTopologyVersion(minVersion uint64) error {
	if c.CPState.GetTopologyVersion() >= minVersion {
		return nil
	}
	logger.Infow("cp-cache: topology version below required, pulling",
		"current", c.CPState.GetTopologyVersion(),
		"required", minVersion)
	return c.refreshTopologySync()
}

// -----------------------------------------------------------------------
// Internal sync (with coalescing)
// -----------------------------------------------------------------------

func (c *CPStateCache) refreshSchemaSync() error {
	return c.doRefresh(func(conn *grpc.ClientConn) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		client := pb.NewSchemaServiceClient(conn)
		resp, err := client.PullSchema(ctx, &pb.PullSchemaRequest{
			SinceSchemaVersion: c.CPState.GetSchemaVersion(),
		})
		if err != nil {
			return fmt.Errorf("PullSchema: %w", err)
		}

		c.CPState.Mu().Lock()
		for _, ks := range resp.Buckets {
			c.CPState.Buckets[ks.Name] = ks
		}
		if resp.SchemaVersion > c.CPState.SchemaVersion {
			c.CPState.SchemaVersion = resp.SchemaVersion
		}
		c.CPState.Mu().Unlock()

		c.saveToDisk()
		return nil
	})
}

func (c *CPStateCache) refreshTopologySync() error {
	return c.doRefresh(func(conn *grpc.ClientConn) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		client := pb.NewTopologyServiceClient(conn)
		resp, err := client.PullTopology(ctx, &pb.PullTopologyRequest{
			SinceTopologyVersion: c.CPState.GetTopologyVersion(),
		})
		if err != nil {
			return fmt.Errorf("PullTopology: %w", err)
		}
		if resp.Snapshot == nil {
			return nil
		}

		c.applyTopologySnapshot(resp.Snapshot)
		c.saveToDisk()
		return nil
	})
}

// doRefresh coalesces concurrent refresh requests: only one in flight at a time.
func (c *CPStateCache) doRefresh(fn func(*grpc.ClientConn) error) error {
	c.refreshMu.Lock()
	if c.refreshing {
		done := c.refreshDone
		c.refreshMu.Unlock()
		<-done
		return nil
	}
	c.refreshing = true
	c.refreshDone = make(chan struct{})
	c.refreshMu.Unlock()

	defer func() {
		c.refreshMu.Lock()
		c.refreshing = false
		close(c.refreshDone)
		c.refreshMu.Unlock()
	}()

	conn, err := c.GetConn()
	if err != nil {
		c.cpAvailable.Store(false)
		return err
	}

	err = fn(conn)
	if err != nil {
		// Connection may be stale — reset so next call reconnects (#2 failover)
		c.resetConn()
		c.cpAvailable.Store(false)
	} else {
		c.cpAvailable.Store(true)
	}
	return err
}

// -----------------------------------------------------------------------
// Background poll (soft signal)
// -----------------------------------------------------------------------

func (c *CPStateCache) pollLoop() {
	defer c.wg.Done()

	if c.CPState.GetTopologyVersion() == 0 {
		_ = c.refreshSchemaSync()
		_ = c.refreshTopologySync()
	}

	backoff := c.interval
	maxBackoff := 60 * time.Second
	timer := time.NewTimer(backoff)
	defer timer.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case <-timer.C:
			errS := c.refreshSchemaSync()
			errT := c.refreshTopologySync()

			if errS != nil || errT != nil {
				// Exponential backoff when CP unreachable
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
				logger.Warnw("cp-cache: CP unreachable, backing off",
					"next_retry", backoff)
			} else {
				backoff = c.interval
			}
			timer.Reset(backoff)
		}
	}
}

// -----------------------------------------------------------------------
// Topology snapshot application
// -----------------------------------------------------------------------

func (c *CPStateCache) applyTopologySnapshot(snap *pb.TopologySnapshot) {
	c.CPState.Mu().Lock()
	defer c.CPState.Mu().Unlock()

	if snap.TopologyVersion <= c.CPState.TopologyVersion {
		return
	}

	c.CPState.Nodes = make(map[string]*pb.NodeDescriptor)
	for _, n := range snap.Nodes {
		c.CPState.Nodes[n.NodeId] = n
	}

	c.CPState.Ranges = make(map[string]*pb.RangePlan)
	for _, rng := range snap.Ranges {
		c.CPState.Ranges[rng.RangeId] = rng
	}

	c.CPState.TopologyVersion = snap.TopologyVersion
}

// -----------------------------------------------------------------------
// Connection management with failover (#2)
// -----------------------------------------------------------------------

// GetConn returns a healthy gRPC connection to a CP voter, creating or
// reconnecting as needed. The connection is cached and reused across calls.
func (c *CPStateCache) GetConn() (*grpc.ClientConn, error) {
	c.connMu.Lock()
	defer c.connMu.Unlock()

	// Reuse if healthy
	if c.conn != nil {
		state := c.conn.GetState()
		if state != connectivity.Shutdown && state != connectivity.TransientFailure {
			return c.conn, nil
		}
		// Stale connection — close and reconnect
		_ = c.conn.Close()
		c.conn = nil
	}

	// No longer blocks on startup if CP voters are unreachable.
	for _, addr := range c.voterAddrs {
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err == nil {
			c.conn = conn
			logger.Infow("cp-cache: connected to CP voter", "addr", addr)
			return conn, nil
		}
	}

	return nil, fmt.Errorf("cannot connect to any CP voter: %v", c.voterAddrs)
}

// resetConn closes the current connection so the next getConn retries all voters.
func (c *CPStateCache) resetConn() {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}

// -----------------------------------------------------------------------
// Disk persistence
// -----------------------------------------------------------------------

type diskSnapshot struct {
	Buckets         map[string]*pb.BucketDefinition `json:"buckets"`
	SchemaVersion   uint64                          `json:"schema_version"`
	Nodes           map[string]*pb.NodeDescriptor   `json:"nodes"`
	Ranges          map[string]*pb.RangePlan        `json:"ranges"`
	TopologyVersion uint64                          `json:"topology_version"`
}

func (c *CPStateCache) saveToDisk() {
	if c.cachePath == "" {
		return
	}

	c.CPState.Mu().RLock()
	snap := diskSnapshot{
		Buckets:         c.CPState.Buckets,
		SchemaVersion:   c.CPState.SchemaVersion,
		Nodes:           c.CPState.Nodes,
		Ranges:          c.CPState.Ranges,
		TopologyVersion: c.CPState.TopologyVersion,
	}
	c.CPState.Mu().RUnlock()

	data, err := json.Marshal(snap)
	if err != nil {
		logger.Errorw("cp-cache: save error", "error", err)
		return
	}

	tmp := c.cachePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		logger.Errorw("cp-cache: write tmp", "error", err)
		return
	}
	if err := os.Rename(tmp, c.cachePath); err != nil {
		logger.Errorw("cp-cache: rename", "error", err)
	}
}

func (c *CPStateCache) loadFromDisk() error {
	if c.cachePath == "" {
		return fmt.Errorf("no cache path")
	}

	data, err := os.ReadFile(c.cachePath)
	if err != nil {
		return err
	}

	var snap diskSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}

	c.CPState.Mu().Lock()
	defer c.CPState.Mu().Unlock()

	if snap.Buckets != nil {
		c.CPState.Buckets = snap.Buckets
	}
	c.CPState.SchemaVersion = snap.SchemaVersion
	if snap.Nodes != nil {
		c.CPState.Nodes = snap.Nodes
	}
	if snap.Ranges != nil {
		c.CPState.Ranges = snap.Ranges
	}
	c.CPState.TopologyVersion = snap.TopologyVersion

	return nil
}
