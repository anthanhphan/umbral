// Package services contains core domain services for the dataplane.
// coordinator.go implements quorum coordination logic for writes and reads.
// It depends only on port interfaces, NOT on infrastructure directly.
package coordinator

import (
	"bytes"
	"context"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/common/hlc"
	"github.com/anthanhphan/umbral/internal/dataplane/core/domain"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
	"github.com/anthanhphan/umbral/internal/dataplane/core/services/routing"
	"github.com/anthanhphan/umbral/pkg/tracing"
)

// Coordinator handles quorum writes and reads across replicas.
type Coordinator struct {
	nodeID           string
	clock            *hlc.Clock
	router           *routing.Router
	transport        ports.ReplicaTransport
	refresher        ports.TopologyRefresher // nil = no auto-refresh
	scorer           ports.HealthScorer
	speculativeDelay time.Duration
	replicaTimeout   time.Duration

	ctx    context.Context
	cancel context.CancelFunc
}

// NewCoordinator creates a new Coordinator.
func NewCoordinator(nodeID string, clock *hlc.Clock, router *routing.Router, transport ports.ReplicaTransport, scorer ports.HealthScorer) *Coordinator {
	ctx, cancel := context.WithCancel(context.Background())
	return &Coordinator{
		nodeID:           nodeID,
		clock:            clock,
		router:           router,
		transport:        transport,
		scorer:           scorer,
		ctx:              ctx,
		cancel:           cancel,
		speculativeDelay: constants.DefaultSpeculativeDelay,
		replicaTimeout:   constants.DefaultReplicaTimeout,
	}
}

// Stop cancels all background goroutines.
func (c *Coordinator) Stop() {
	c.cancel()
}

// SetTopologyRefresher sets the refresher for stale topology handling.
func (c *Coordinator) SetTopologyRefresher(r ports.TopologyRefresher) {
	c.refresher = r
}

// WriteToPeersWithRetry wraps WriteToPeers with automatic retry on stale topology errors.
func (c *Coordinator) WriteToPeersWithRetry(
	ctx context.Context,
	record *pb.ObjectRecord,
	resolve func() (*domain.RoutingInfo, error),
	cl domain.CLSpec,
	opts ...domain.WriteOption,
) (*domain.WriteResult, error) {
	var lastErr error
	for attempt := 0; attempt < constants.MaxWriteRetries; attempt++ {
		info, err := resolve()
		if err != nil {
			return nil, err
		}

		wr, err := c.WriteToPeers(ctx, record, info, cl, opts...)
		if err == nil {
			return wr, nil
		}
		lastErr = err

		if wr != nil && wr.StaleTopology && c.refresher != nil {
			logger.Warnw("coordinator: stale topology, refreshing", "attempt", attempt+1)
			if refreshErr := c.refresher.RefreshTopology(); refreshErr != nil {
				logger.Warnw("coordinator: CP unreachable, using cached topology", "error", refreshErr)
				break
			}
			continue
		}
		return wr, err
	}
	return nil, fmt.Errorf("write failed after %d retries: %w", constants.MaxWriteRetries, lastErr)
}

// WriteToPeers sends PutObject to all replicas and waits for CL acknowledgments.
func (c *Coordinator) WriteToPeers(ctx context.Context, record *pb.ObjectRecord, info *domain.RoutingInfo, cl domain.CLSpec, opts ...domain.WriteOption) (*domain.WriteResult, error) {
	if len(info.Replicas) == 0 {
		return nil, fmt.Errorf("no replicas")
	}

	var wopts domain.WriteOpts
	for _, o := range opts {
		o(&wopts)
	}

	_, traceID := tracing.EnsureTraceID(ctx)
	fence := &pb.FenceHeader{
		TopologyVersion: info.TopologyVersion,
		RangeEpoch:      info.RangeEpoch,
		RangeId:         info.RangeID,
		CoordinatorId:   c.nodeID,
		TraceId:         traceID,
	}

	req := &pb.PutObjectRequest{
		Fence:  fence,
		Record: record,
	}

	results := c.dispatchWrites(ctx, info.Replicas, req)
	wr, err := c.collectAcks(ctx, results, len(info.Replicas), cl, wopts)
	if err != nil {
		return wr, err
	}

	return wr, nil
}

type replicaResult struct {
	nodeID string
	resp   *pb.PutObjectResponse
	err    error
}

func (c *Coordinator) dispatchWrites(ctx context.Context, replicas []string, req *pb.PutObjectRequest) <-chan replicaResult {
	results := make(chan replicaResult, len(replicas))
	for _, nodeID := range replicas {
		go func(nid string) {
			rctx, cancel := context.WithTimeout(ctx, c.replicaTimeout)
			defer cancel()
			resp, err := c.transport.SendPutObject(rctx, nid, req)
			results <- replicaResult{nodeID: nid, resp: resp, err: err}
		}(nodeID)
	}
	return results
}

func (c *Coordinator) collectAcks(ctx context.Context, results <-chan replicaResult, totalReplicas int, cl domain.CLSpec, wopts domain.WriteOpts) (*domain.WriteResult, error) {
	wr := &domain.WriteResult{}
	received := 0

	for received < totalReplicas {
		select {
		case <-ctx.Done():
			return wr, ctx.Err()
		case rr := <-results:
			received++
			c.processReplicaResult(rr, wr)
		}

		if cl.ClMet(wr.Applied) {
			c.handleLateReplicas(results, totalReplicas-received, wr, wopts)
			break
		}
	}

	if !cl.ClMet(wr.Applied) {
		return wr, fmt.Errorf("quorum not met: need %d, got applied=%d", cl.Required, wr.Applied)
	}

	return wr, nil
}

func (c *Coordinator) processReplicaResult(rr replicaResult, wr *domain.WriteResult) {
	wr.Mu.Lock()
	defer wr.Mu.Unlock()

	if rr.err != nil {
		logger.Warnw("coordinator: replica write error", "node", rr.nodeID, "error", rr.err)
		wr.Failed++
		wr.Errors = append(wr.Errors, rr.err)
		wr.FailedNodes = append(wr.FailedNodes, rr.nodeID)
	} else if rr.resp.Error != nil {
		logger.Warnw("coordinator: replica returned error", "node", rr.nodeID, "code", rr.resp.Error.Code, "msg", rr.resp.Error.Message,
			"current_topo_ver", rr.resp.Error.CurrentTopologyVersion)
		wr.Failed++
		wr.Errors = append(wr.Errors, fmt.Errorf("replica %s: %s", rr.nodeID, rr.resp.Error.Message))
		wr.FailedNodes = append(wr.FailedNodes, rr.nodeID)
		if domain.IsStaleTopologyError(rr.resp.Error) {
			wr.StaleTopology = true
		}
	} else if rr.resp.Applied {
		wr.Applied++
	} else if rr.resp.IgnoredAsStale {
		wr.Stale++
		wr.Applied++
	}
}

func (c *Coordinator) handleLateReplicas(results <-chan replicaResult, remaining int, wr *domain.WriteResult, wopts domain.WriteOpts) {
	if remaining <= 0 {
		return
	}
	hintFn := wopts.LateHintFn
	go func() {
		for j := 0; j < remaining; j++ {
			select {
			case rr := <-results:
				if rr.err != nil || (rr.resp != nil && rr.resp.Error != nil) {
					wr.Mu.Lock()
					wr.FailedNodes = append(wr.FailedNodes, rr.nodeID)
					wr.Mu.Unlock()
					if hintFn != nil {
						hintFn(rr.nodeID)
					}
				}
			case <-c.ctx.Done():
				return
			}
		}
	}()
}

// ReadFromPeers reads from replicas using digest-based quorum read.
func (c *Coordinator) ReadFromPeers(ctx context.Context, key *pb.KeyRef, info *domain.RoutingInfo, cl int) (*domain.ReadResult, error) {
	if len(info.Replicas) == 0 {
		return nil, fmt.Errorf("no replicas")
	}

	_, readTraceID := tracing.EnsureTraceID(ctx)
	fence := &pb.FenceHeader{
		TopologyVersion: info.TopologyVersion,
		RangeEpoch:      info.RangeEpoch,
		RangeId:         info.RangeID,
		CoordinatorId:   c.nodeID,
		TraceId:         readTraceID,
	}

	// 1. Fire full GetObject to bestNode and optionally a speculative read
	fullCh := make(chan fullResult, len(info.Replicas))
	bestNode := info.Replicas[0]
	c.dispatchFullRead(ctx, bestNode, fence, key, fullCh)

	// 2. Concurrently fire GetDigest to cl-1 replicas to fulfill Quorum
	digestCh, digestCount := c.dispatchDigests(ctx, info.Replicas, fence, key, cl)

	// 3. Wait for GetObject response
	fullResp, err := c.waitForFullRead(ctx, fullCh, info.Replicas, fence, key)
	if err != nil {
		return nil, err
	}

	result := &domain.ReadResult{
		Record: fullResp.Record,
		Found:  fullResp.Found,
	}

	if !fullResp.Found {
		return result, nil
	}

	// 4. If CL=1, skip digest gathering (fire async read repair by chance)
	if cl <= 1 {
		if len(info.Replicas) > 1 && fastRand()%100 < constants.ReadRepairProbability {
			go c.asyncDigestCheck(result.Record, info)
		}
		return result, nil
	}

	// 5. Gather digests and determine if repair is needed
	repairStale, newerNodeID := c.gatherDigests(ctx, digestCh, digestCount, result, fullResp.Record)

	// 6. If we found a newer version during digest check, fetch it
	if newerNodeID != "" {
		newResp, fetchErr := c.fetchNewerVersion(ctx, newerNodeID, fence, key)
		if fetchErr == nil && newResp.Error == nil && newResp.Found {
			repairStale = append(repairStale, bestNode)
			result.Record = newResp.Record
			result.Found = newResp.Found
		}
	}

	result.NeedRepair = repairStale

	// 7. Fire Read Repair asynchronously if needed
	if len(result.NeedRepair) > 0 && result.Record != nil {
		go c.readRepair(result.Record, result.NeedRepair, info, false)
	}

	return result, nil
}

type fullResult struct {
	nodeID string
	resp   *pb.GetObjectResponse
	err    error
}

type digestResult struct {
	nodeID string
	digest *pb.Digest
	found  bool
	err    error
}

func (c *Coordinator) dispatchFullRead(ctx context.Context, nodeID string, fence *pb.FenceHeader, key *pb.KeyRef, out chan<- fullResult) {
	go func() {
		rctx, cancel := context.WithTimeout(ctx, c.replicaTimeout)
		defer cancel()
		resp, err := c.transport.SendGetObject(rctx, nodeID, &pb.GetObjectRequest{Fence: fence, Key: key})
		out <- fullResult{nodeID: nodeID, resp: resp, err: err}
	}()
}

func (c *Coordinator) dispatchDigests(ctx context.Context, replicas []string, fence *pb.FenceHeader, key *pb.KeyRef, cl int) (<-chan digestResult, int) {
	digestCh := make(chan digestResult, len(replicas)-1)
	digestCount := 0

	if cl > 1 {
		for i := 1; i < len(replicas) && digestCount < cl-1; i++ {
			digestCount++
			go func(nid string) {
				rctx, cancel := context.WithTimeout(ctx, c.replicaTimeout)
				defer cancel()
				resp, err := c.transport.SendGetDigest(rctx, nid, &pb.GetDigestRequest{Fence: fence, Key: key})
				if err != nil {
					digestCh <- digestResult{nodeID: nid, err: err}
					return
				}
				if resp.Error != nil {
					digestCh <- digestResult{nodeID: nid, err: fmt.Errorf("%s", resp.Error.Message)}
					return
				}
				digestCh <- digestResult{
					nodeID: nid,
					digest: resp.Digest,
					found:  resp.Found,
				}
			}(replicas[i])
		}
	}
	return digestCh, digestCount
}

func (c *Coordinator) waitForFullRead(ctx context.Context, fullCh chan fullResult, replicas []string, fence *pb.FenceHeader, key *pb.KeyRef) (*pb.GetObjectResponse, error) {
	specSent := false
	maxFullResults := 1
	consumedFull := 0
	nextFallback := 2
	timer := time.NewTimer(c.speculativeDelay)
	defer timer.Stop()

	for {
		select {
		case fr := <-fullCh:
			consumedFull++
			if fr.err == nil && fr.resp.Error == nil {
				return fr.resp, nil
			}
			if consumedFull >= maxFullResults {
				if nextFallback < len(replicas) {
					fallbackNode := replicas[nextFallback]
					nextFallback++
					maxFullResults++
					c.dispatchFullRead(ctx, fallbackNode, fence, key, fullCh)
					continue
				}
				errMsg := "all full reads failed"
				if fr.err != nil {
					errMsg = fr.err.Error()
				} else if fr.resp.Error != nil {
					errMsg = fr.resp.Error.Message
				}
				return nil, fmt.Errorf("full read from %s: %s", fr.nodeID, errMsg)
			}
		case <-timer.C:
			if !specSent && len(replicas) > 1 {
				specSent = true
				maxFullResults = 2
				nextFallback = 2
				specNode := replicas[1]
				c.dispatchFullRead(ctx, specNode, fence, key, fullCh)
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *Coordinator) gatherDigests(ctx context.Context, digestCh <-chan digestResult, count int, result *domain.ReadResult, fullRecord *pb.ObjectRecord) ([]string, string) {
	var repairStale []string
	var newerNodeID string
	for i := 0; i < count; i++ {
		select {
		case <-ctx.Done():
			return repairStale, newerNodeID
		case dr := <-digestCh:
			if dr.err != nil {
				continue
			}
			if !dr.found && result.Found {
				repairStale = append(repairStale, dr.nodeID)
				continue
			}
			if dr.found && result.Found {
				cmp := hlc.CompareVersions(fullRecord.Version, dr.digest.Version)
				if cmp > 0 {
					repairStale = append(repairStale, dr.nodeID)
				} else if cmp < 0 {
					newerNodeID = dr.nodeID
				} else if !bytes.Equal(fullRecord.ValueHash, dr.digest.ValueHash) {
					logger.Warnw("coordinator: read-repair: hash mismatch at same version",
						"key", result.Record.Key.ObjectKey, "node", dr.nodeID)
					repairStale = append(repairStale, dr.nodeID)
				}
			}
		}
	}
	return repairStale, newerNodeID
}

func (c *Coordinator) fetchNewerVersion(ctx context.Context, nodeID string, fence *pb.FenceHeader, key *pb.KeyRef) (*pb.GetObjectResponse, error) {
	return c.transport.SendGetObject(ctx, nodeID, &pb.GetObjectRequest{Fence: fence, Key: key})
}

func (c *Coordinator) readRepair(record *pb.ObjectRecord, staleNodes []string, info *domain.RoutingInfo, syncRepair bool) {
	if len(record.Value) > 0 && record.ValueCrc32 != 0 {
		actual := crc32.ChecksumIEEE(record.Value)
		if actual != record.ValueCrc32 {
			logger.Warnw("read-repair: CRC mismatch, skipping repair to prevent corruption spread",
				"key", record.Key.ObjectKey, "expected", record.ValueCrc32, "actual", actual)
			return
		}
	}

	freshFence := &pb.FenceHeader{
		TopologyVersion: c.router.GetTopologyVersion(),
		RangeEpoch:      info.RangeEpoch,
		RangeId:         info.RangeID,
		CoordinatorId:   c.nodeID,
	}

	req := &pb.PutObjectRequest{
		Fence:  freshFence,
		Record: record,
	}

	var wg sync.WaitGroup
	if syncRepair {
		wg.Add(len(staleNodes))
	}

	for _, nodeID := range staleNodes {
		go func(nid string) {
			if syncRepair {
				defer wg.Done()
			}
			repairCtx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
			defer cancel()
			if _, err := c.transport.SendPutObject(repairCtx, nid, req); err != nil {
				logger.Warnw("read-repair: failed", "node", nid, "error", err)
			}
		}(nodeID)
	}

	if syncRepair {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			logger.Warnw("read-repair: synchronous repair timed out", "key", record.Key.ObjectKey)
		case <-c.ctx.Done():
		}
	}
}

func (c *Coordinator) asyncDigestCheck(record *pb.ObjectRecord, info *domain.RoutingInfo) {
	if len(info.Replicas) < 2 || record == nil || record.Key == nil {
		return
	}

	fence := &pb.FenceHeader{
		TopologyVersion: info.TopologyVersion,
		RangeEpoch:      info.RangeEpoch,
		RangeId:         info.RangeID,
		CoordinatorId:   c.nodeID,
	}

	checkCtx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
	defer cancel()

	var staleNodes []string
	for i := 1; i < len(info.Replicas); i++ {
		resp, err := c.transport.SendGetDigest(checkCtx, info.Replicas[i], &pb.GetDigestRequest{
			Fence: fence,
			Key:   record.Key,
		})
		if err != nil || resp.Error != nil {
			continue
		}
		if !resp.Found {
			staleNodes = append(staleNodes, info.Replicas[i])
		} else if resp.Digest != nil {
			cmp := hlc.CompareVersions(record.Version, resp.Digest.Version)
			if cmp > 0 {
				staleNodes = append(staleNodes, info.Replicas[i])
			} else if cmp == 0 && !bytes.Equal(record.ValueHash, resp.Digest.ValueHash) {
				staleNodes = append(staleNodes, info.Replicas[i])
			}
		}
	}

	if len(staleNodes) > 0 {
		c.readRepair(record, staleNodes, info, false)
	}
}

func fastRand() uint32 {
	return rand.Uint32()
}
