package grpc

import (
	"context"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/anthanhphan/umbral/internal/controlplane/core/ports"
)

// LeaderConnPool caches a gRPC connection to the current Raft leader.
// It re-dials only when the leader address changes.
type LeaderConnPool struct {
	mu         sync.Mutex
	conn       *grpc.ClientConn
	leaderAddr string
	grpcPort   string // gRPC port to use when converting Raft leader addr
}

// NewLeaderConnPool creates a new leader connection pool.
// grpcPort is the port to use for gRPC connections (e.g., "9000").
func NewLeaderConnPool(grpcPort string) *LeaderConnPool {
	return &LeaderConnPool{grpcPort: grpcPort}
}

// Get returns a gRPC connection to the current leader, reusing a cached
// connection if the leader has not changed.
func (p *LeaderConnPool) Get(ctx context.Context, consensus ports.ConsensusProvider) (*grpc.ClientConn, error) {
	addr := consensus.LeaderAddr()
	if addr == "" {
		return nil, status.Error(codes.Unavailable, "no leader elected")
	}

	// LeaderAddr returns the Raft transport address (e.g., "node-1:9001").
	// Convert to gRPC address using configured gRPC port.
	host, _, err := net.SplitHostPort(addr)
	if err == nil {
		addr = net.JoinHostPort(host, p.grpcPort)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Reuse existing connection if leader hasn't changed
	if p.conn != nil && p.leaderAddr == addr {
		return p.conn, nil
	}

	// Close stale connection
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}

	// Dial new leader
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}

	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "dial leader %s: %v", addr, err)
	}

	p.conn = conn
	p.leaderAddr = addr
	return conn, nil
}

// Close closes the cached connection.
func (p *LeaderConnPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}
}
