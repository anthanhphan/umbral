package sdk

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

const defaultPerAttemptTimeout = 10 * time.Second

// node represents a single data-plane node with its own gRPC connection.
type node struct {
	addr    string
	conn    *grpc.ClientConn
	file    pb.FileServiceClient
	schema  pb.SchemaServiceClient
	healthy atomic.Bool
}

// nodePool manages connections to multiple Umbral data nodes.
// It provides round-robin load balancing with automatic failover
// and background health checking.
type nodePool struct {
	nodes   []*node
	counter atomic.Uint64

	healthInterval time.Duration
	pingTimeout    time.Duration
	maxRetries     int
	grpcOpts       []grpc.DialOption

	stopCh chan struct{}
	wg     sync.WaitGroup
}

type nodePoolConfig struct {
	addrs          []string
	healthInterval time.Duration
	pingTimeout    time.Duration
	maxRetries     int
	grpcOpts       []grpc.DialOption
}

func newNodePool(cfg nodePoolConfig) (*nodePool, error) {
	if len(cfg.addrs) == 0 {
		return nil, fmt.Errorf("umbral: at least one address is required")
	}

	maxRetries := cfg.maxRetries
	if maxRetries <= 0 {
		maxRetries = len(cfg.addrs)
	}

	healthInterval := cfg.healthInterval
	if healthInterval <= 0 {
		healthInterval = 10 * time.Second
	}

	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	dialOpts = append(dialOpts, cfg.grpcOpts...)

	nodes := make([]*node, 0, len(cfg.addrs))
	for _, addr := range cfg.addrs {
		conn, err := grpc.NewClient(addr, dialOpts...)
		if err != nil {
			// Close already-created connections on failure
			for _, n := range nodes {
				_ = n.conn.Close()
			}
			return nil, fmt.Errorf("umbral: create connection to %s: %w", addr, err)
		}

		n := &node{
			addr:   addr,
			conn:   conn,
			file:   pb.NewFileServiceClient(conn),
			schema: pb.NewSchemaServiceClient(conn),
		}
		n.healthy.Store(true) // optimistic: assume healthy until proven otherwise
		nodes = append(nodes, n)
	}

	pool := &nodePool{
		nodes:          nodes,
		healthInterval: healthInterval,
		pingTimeout:    cfg.pingTimeout, // Add to struct instantiation
		maxRetries:     maxRetries,
		grpcOpts:       dialOpts,
		stopCh:         make(chan struct{}),
	}

	// Start background health checker
	pool.wg.Add(1)
	go pool.healthCheckLoop()

	return pool, nil
}

// do executes fn on a healthy node, retrying on a different node on failure.
// Each attempt is wrapped with a per-attempt timeout so that unresponsive
// nodes (e.g. paused containers) fail fast instead of consuming the entire
// parent context deadline. The attemptCtx passed to fn has the per-attempt
// timeout applied — callers should use it for gRPC calls.
func (p *nodePool) do(ctx context.Context, fn func(attemptCtx context.Context, n *node) error) error {
	var lastErr error
	total := uint64(len(p.nodes))
	start := p.counter.Add(1) - 1

	retries := p.maxRetries
	if retries > int(total) {
		retries = int(total)
	}

	for i := 0; i < retries; i++ {
		n := p.nodes[(start+uint64(i))%total]
		if i > 0 && !n.healthy.Load() {
			continue // skip known-unhealthy on retries
		}

		// Per-attempt timeout: if the parent context has a shorter deadline,
		// context.WithTimeout will use the shorter one.
		attemptCtx, cancel := context.WithTimeout(ctx, defaultPerAttemptTimeout)

		err := fn(attemptCtx, n)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err

		// Mark this node as potentially unhealthy
		n.healthy.Store(false)
	}

	return fmt.Errorf("umbral: all %d attempts failed, last error: %w", retries, lastErr)
}

// healthCheckLoop periodically checks connectivity to all nodes.
func (p *nodePool) healthCheckLoop() {
	defer p.wg.Done()

	// Run an immediate check so paused nodes are detected quickly.
	p.checkAllNodes()

	ticker := time.NewTicker(p.healthInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			p.checkAllNodes()
		}
	}
}

// checkAllNodes probes each node's gRPC connection state and application readiness.
func (p *nodePool) checkAllNodes() {
	for _, n := range p.nodes {
		state := n.conn.GetState()
		wasHealthy := n.healthy.Load()

		isTCPReady := state == connectivity.Ready || state == connectivity.Idle
		isAppReady := false

		if isTCPReady {
			// TCP is connected, but is the Umbral coordinator awake and serving?
			// We perform a lightweight, side-effect-free ping: pulling schema version 0.
			ctx, cancel := context.WithTimeout(context.Background(), p.pingTimeout)
			_, err := n.schema.PullSchema(ctx, &pb.PullSchemaRequest{SinceSchemaVersion: 0})
			cancel()

			if err == nil {
				isAppReady = true
			}
		}

		if isAppReady {
			n.healthy.Store(true)
		} else {
			n.healthy.Store(false)
			// Trigger reconnect attempt for transient failures
			if state == connectivity.TransientFailure {
				n.conn.Connect()
			}
		}

		// Log state transitions
		isNowHealthy := n.healthy.Load()
		if wasHealthy != isNowHealthy {
			_ = isNowHealthy // state transition happened (logging hook point)
		}
	}
}

// healthyCount returns the number of currently healthy nodes.
func (p *nodePool) healthyCount() int {
	count := 0
	for _, n := range p.nodes {
		if n.healthy.Load() {
			count++
		}
	}
	return count
}

// close shuts down all connections and stops the health checker.
func (p *nodePool) close() {
	close(p.stopCh)
	p.wg.Wait()

	for _, n := range p.nodes {
		_ = n.conn.Close()
	}
}
