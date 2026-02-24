package sdk

import (
	"fmt"

	"google.golang.org/grpc"
)

// Client is the main entry point for interacting with an Umbral cluster.
// It manages connections to multiple data nodes with automatic failover,
// health-aware round-robin load balancing, and background health checking.
//
// When a node becomes unreachable, operations are transparently retried
// on the next healthy node. The Client is safe for concurrent use.
type Client struct {
	pool *nodePool
	cfg  clientConfig
}

// NewClient creates a new Umbral client connected to the given data nodes.
// Provide one or more node addresses in "host:port" format.
//
// The client distributes operations across all healthy nodes using round-robin
// load balancing. If a node fails, the operation is automatically retried
// on the next available node.
//
//	client, err := sdk.NewClient(
//	    []string{"node1:9000", "node2:9000", "node3:9000"},
//	    sdk.WithChunkSize(512 * 1024),
//	    sdk.WithHealthCheckInterval(15 * time.Second),
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer client.Close()
//
// NewClient initializes a new Client and its connection pool.
func NewClient(addrs []string, opts ...Option) (*Client, error) {
	if len(addrs) == 0 {
		return nil, fmt.Errorf("umbral: at least one address is required")
	}

	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}

	// Add intrinsic gRPC flow-control constraints. This ensures the Sender
	// doesn't indefinitely stream gigabytes into the Go runtime HTTP/2 buffer
	// natively without getting window ACKs from the remote node.
	cfg.grpcDialOpts = append(cfg.grpcDialOpts,
		grpc.WithInitialWindowSize(8*1024*1024),      // 8MB per stream
		grpc.WithInitialConnWindowSize(16*1024*1024), // 16MB per underlying TCP conn
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(10*1024*1024),
			grpc.MaxCallSendMsgSize(10*1024*1024),
		),
	)

	pool, err := newNodePool(nodePoolConfig{
		addrs:          addrs,
		healthInterval: cfg.healthCheckInterval,
		pingTimeout:    cfg.pingTimeout,
		maxRetries:     cfg.maxRetries,
		grpcOpts:       cfg.grpcDialOpts,
	})
	if err != nil {
		return nil, err
	}

	return &Client{
		pool: pool,
		cfg:  cfg,
	}, nil
}

// Close releases all underlying gRPC connections and stops health checking.
func (c *Client) Close() error {
	if c.pool != nil {
		c.pool.close()
	}
	return nil
}

// HealthyNodes returns the number of currently healthy nodes.
func (c *Client) HealthyNodes() int {
	return c.pool.healthyCount()
}

// TotalNodes returns the total number of configured nodes.
func (c *Client) TotalNodes() int {
	return len(c.pool.nodes)
}
