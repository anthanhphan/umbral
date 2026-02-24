// Package hints also provides a background scheduler for delivering
// stored hints to recovered nodes via gRPC.
package hintstore

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
)

// LivenessChecker checks whether a node is alive.
type LivenessChecker interface {
	IsAlive(nodeID string) bool
}

// Scheduler periodically checks for pending hints and delivers them
// to recovered nodes via the HintService gRPC endpoint.
type Scheduler struct {
	store                   *HintStore
	liveness                LivenessChecker
	resolver                ports.NodeResolver
	connProvider            ports.ConnProvider // shared pool (optional)
	interval                time.Duration
	maxConcurrentDeliveries int // max parallel target deliveries
	stopCh                  chan struct{}
	wg                      sync.WaitGroup

	// Fallback connection pool (used when connProvider is nil)
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// NewScheduler creates a new hint delivery scheduler.
func NewScheduler(store *HintStore, liveness LivenessChecker, resolver ports.NodeResolver, interval time.Duration) *Scheduler {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return &Scheduler{
		store:                   store,
		liveness:                liveness,
		resolver:                resolver,
		interval:                interval,
		maxConcurrentDeliveries: 3,
		stopCh:                  make(chan struct{}),
		conns:                   make(map[string]*grpc.ClientConn),
	}
}

// SetConnProvider sets the shared connection pool provider.
// When set, hint delivery uses coordinator's pool with TLS + circuit breakers.
func (s *Scheduler) SetConnProvider(cp ports.ConnProvider) {
	s.connProvider = cp
}

// Start begins the background hint delivery loop.
func (s *Scheduler) Start() {
	s.wg.Add(1)
	go s.run()
}

// Stop shuts down the scheduler.
func (s *Scheduler) Stop() {
	close(s.stopCh)
	s.wg.Wait()

	s.mu.Lock()
	for _, conn := range s.conns {
		_ = conn.Close()
	}
	s.conns = make(map[string]*grpc.ClientConn)
	s.mu.Unlock()
}

func (s *Scheduler) run() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.deliverPending()
			s.store.PurgeExpired()
		}
	}
}

func (s *Scheduler) deliverPending() {
	targets := s.store.PendingTargets()

	// Limit concurrent deliveries to avoid overwhelming recovering nodes
	sem := make(chan struct{}, s.maxConcurrentDeliveries)
	var wg sync.WaitGroup

	for _, targetNodeID := range targets {
		if !s.liveness.IsAlive(targetNodeID) {
			continue
		}

		sem <- struct{}{} // acquire
		wg.Add(1)
		go func(nid string) {
			defer wg.Done()
			defer func() { <-sem }() // release
			s.deliverBatched(nid)
		}(targetNodeID)
	}
	wg.Wait()
}

// deliverBatched delivers hints to a single target in batches.
// Uses peek/ack pattern: hints are only removed after confirmed delivery,
// preventing data loss on transient failures.
func (s *Scheduler) deliverBatched(targetNodeID string) {
	for {
		hints, token := s.store.PeekHintsBatch(targetNodeID)
		if len(hints) == 0 {
			return
		}
		if err := s.deliver(targetNodeID, hints); err != nil {
			logger.Errorw("hint-scheduler: failed to deliver hints",
				"count", len(hints), "target", targetNodeID, "error", err)
			return // hints remain in store for next cycle
		}
		s.store.AckHintsBatch(targetNodeID, token)
		logger.Infow("hint-scheduler: delivered hints",
			"count", len(hints), "target", targetNodeID)
	}
}

func (s *Scheduler) deliver(targetNodeID string, hintList []Hint) error {
	conn, err := s.getConn(targetNodeID)
	if err != nil {
		return err
	}

	client := pb.NewHintServiceClient(conn)

	// Convert to proto HintRecords
	records := make([]*pb.HintRecord, 0)
	for _, h := range hintList {
		records = append(records, &pb.HintRecord{
			TargetNodeId:  h.TargetNodeID,
			Record:        h.Record,
			CreatedUnixMs: uint64(h.CreatedAt),
			TtlSeconds:    h.TTLSeconds,
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err = client.DeliverHints(ctx, &pb.DeliverHintsRequest{
		Hints: records,
	})
	return err
}

func (s *Scheduler) getConn(nodeID string) (*grpc.ClientConn, error) {
	// Prefer shared connection pool (has TLS + circuit breakers)
	if s.connProvider != nil {
		return s.connProvider.GetConn(nodeID)
	}

	// Fallback: own pool (for backward compatibility)
	s.mu.Lock()
	defer s.mu.Unlock()

	if conn, ok := s.conns[nodeID]; ok {
		return conn, nil
	}

	addr, ok := s.resolver.GetAddress(nodeID)
	if !ok {
		return nil, fmt.Errorf("unknown node: %s", nodeID)
	}

	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, err
	}

	s.conns[nodeID] = conn
	return conn, nil
}
