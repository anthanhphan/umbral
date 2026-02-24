// Package connpool implements the ReplicaTransport outbound adapter.
// It manages gRPC connection pooling, circuit breaking, and health-aware
// RPC dispatch to replica nodes.
package connpool

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
)

// ConnPool implements ports.ReplicaTransport using a gRPC connection pool
// with circuit breakers and health scoring.
type ConnPool struct {
	nodeID       string
	resolver     ports.NodeResolver
	localReplica ports.LocalReplica // nil = always use gRPC
	scorer       ports.HealthScorer

	mu       sync.RWMutex
	conns    map[string]*grpc.ClientConn
	lastUsed map[string]time.Time

	cbMu     sync.Mutex
	breakers map[string]*CircuitBreaker

	dialOpts []grpc.DialOption
}

// NewConnPool creates a new connection pool.
func NewConnPool(nodeID string, resolver ports.NodeResolver, scorer ports.HealthScorer) *ConnPool {
	return &ConnPool{
		nodeID:   nodeID,
		resolver: resolver,
		scorer:   scorer,
		conns:    make(map[string]*grpc.ClientConn),
		lastUsed: make(map[string]time.Time),
		breakers: make(map[string]*CircuitBreaker),
	}
}

// SetLocalReplica sets the local replica for self-write optimization.
func (p *ConnPool) SetLocalReplica(r ports.LocalReplica) {
	p.localReplica = r
}

func (p *ConnPool) getBreaker(nodeID string) *CircuitBreaker {
	p.cbMu.Lock()
	defer p.cbMu.Unlock()
	cb, ok := p.breakers[nodeID]
	if !ok {
		cb = NewCircuitBreaker(nodeID, 3, 30*time.Second)
		p.breakers[nodeID] = cb
	}
	return cb
}

// GetConn returns a healthy connection to a node.
func (p *ConnPool) GetConn(nodeID string) (*grpc.ClientConn, error) {
	cb := p.getBreaker(nodeID)
	if !cb.Allow() {
		return nil, fmt.Errorf("circuit open for node %s", nodeID)
	}

	p.mu.RLock()
	conn, ok := p.conns[nodeID]
	lastUsed := p.lastUsed[nodeID]
	p.mu.RUnlock()

	if ok {
		state := conn.GetState()
		idle := time.Since(lastUsed) > constants.MaxIdleTime
		if state == connectivity.Shutdown || state == connectivity.TransientFailure || idle {
			p.mu.Lock()
			_ = conn.Close()
			delete(p.conns, nodeID)
			delete(p.lastUsed, nodeID)
			p.mu.Unlock()
		} else {
			p.mu.Lock()
			p.lastUsed[nodeID] = time.Now()
			p.mu.Unlock()
			return conn, nil
		}
	}

	addr, ok := p.resolver.GetAddress(nodeID)
	if !ok {
		return nil, fmt.Errorf("unknown node: %s", nodeID)
	}

	opts := p.dialOpts
	if len(opts) == 0 {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		cb.RecordFailure()
		return nil, fmt.Errorf("dial %s (%s): %w", nodeID, addr, err)
	}

	p.mu.Lock()
	p.conns[nodeID] = conn
	p.lastUsed[nodeID] = time.Now()
	p.mu.Unlock()
	return conn, nil
}

// RemoveConn evicts the connection for a node.
func (p *ConnPool) RemoveConn(nodeID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn, ok := p.conns[nodeID]; ok {
		_ = conn.Close()
		delete(p.conns, nodeID)
		delete(p.lastUsed, nodeID)
	}
}

// CleanupStale evicts unhealthy and idle connections, enforces max pool size.
func (p *ConnPool) CleanupStale() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()

	for nid, conn := range p.conns {
		state := conn.GetState()
		idle := now.Sub(p.lastUsed[nid]) > constants.MaxIdleTime
		if state == connectivity.Shutdown || state == connectivity.TransientFailure || idle {
			_ = conn.Close()
			delete(p.conns, nid)
			delete(p.lastUsed, nid)
		}
	}

	if len(p.conns) > constants.MaxPoolSize {
		type entry struct {
			nid  string
			last time.Time
		}
		entries := make([]entry, 0, len(p.lastUsed))
		for nid, t := range p.lastUsed {
			entries = append(entries, entry{nid: nid, last: t})
		}
		sort.Slice(entries, func(i, j int) bool {
			return entries[i].last.Before(entries[j].last)
		})
		evictCount := len(p.conns) - constants.MaxPoolSize
		for i := 0; i < evictCount && i < len(entries); i++ {
			nid := entries[i].nid
			if conn, ok := p.conns[nid]; ok {
				_ = conn.Close()
				delete(p.conns, nid)
				delete(p.lastUsed, nid)
			}
		}
	}
}

// EvictRemovedNodes closes connections for nodes not in activeNodes.
func (p *ConnPool) EvictRemovedNodes(activeNodes map[string]bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for nid, conn := range p.conns {
		if !activeNodes[nid] {
			_ = conn.Close()
			delete(p.conns, nid)
			delete(p.lastUsed, nid)
		}
	}
}

func (p *ConnPool) recordResult(nodeID string, err error, latency time.Duration) {
	cb := p.getBreaker(nodeID)
	if err != nil {
		cb.RecordFailure()
		if p.scorer != nil {
			p.scorer.RecordFailure(nodeID)
		}
	} else {
		cb.RecordSuccess()
		if p.scorer != nil {
			p.scorer.RecordLatency(nodeID, latency)
		}
	}
}

// SendPutObject sends a PutObject RPC to a replica.
// Uses self-write optimization when nodeID matches local node.
func (p *ConnPool) SendPutObject(ctx context.Context, nodeID string, req *pb.PutObjectRequest) (*pb.PutObjectResponse, error) {
	if p.localReplica != nil && nodeID == p.nodeID {
		return p.localReplica.PutObject(ctx, req)
	}
	conn, err := p.GetConn(nodeID)
	if err != nil {
		return nil, err
	}
	client := pb.NewReplicaServiceClient(conn)
	start := time.Now()
	resp, err := client.PutObject(ctx, req)
	p.recordResult(nodeID, err, time.Since(start))
	return resp, err
}

// SendGetObject sends a GetObject RPC to a replica.
func (p *ConnPool) SendGetObject(ctx context.Context, nodeID string, req *pb.GetObjectRequest) (*pb.GetObjectResponse, error) {
	conn, err := p.GetConn(nodeID)
	if err != nil {
		return nil, err
	}
	client := pb.NewReplicaServiceClient(conn)
	start := time.Now()
	resp, err := client.GetObject(ctx, req)
	p.recordResult(nodeID, err, time.Since(start))
	return resp, err
}

// SendGetDigest sends a GetDigest RPC to a replica.
func (p *ConnPool) SendGetDigest(ctx context.Context, nodeID string, req *pb.GetDigestRequest) (*pb.GetDigestResponse, error) {
	conn, err := p.GetConn(nodeID)
	if err != nil {
		return nil, err
	}
	client := pb.NewReplicaServiceClient(conn)
	start := time.Now()
	resp, err := client.GetDigest(ctx, req)
	p.recordResult(nodeID, err, time.Since(start))
	return resp, err
}

// Close closes all connections.
func (p *ConnPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.conns = make(map[string]*grpc.ClientConn)
}
