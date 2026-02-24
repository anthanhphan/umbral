// Package streaming also provides the BootstrapCoordinator, which runs
// on JOINING nodes to stream data from existing owners before becoming STABLE.
//
// Flow:
//  1. Detect JOINING state from topology snapshot
//  2. For each range this node owns, stream data from an existing owner
//  3. Apply streamed records to local engine (LWW — only newer versions win)
//  4. Call MarkRangeReady to notify CP that this range is bootstrapped
//  5. CP transitions the node to STABLE once all ranges are ready
package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
)

// BootstrapCoordinator streams data for ranges owned by this JOINING node.
type BootstrapCoordinator struct {
	nodeID   string
	engine   ports.StorageEngine
	connProv ports.ConnProvider
	topo     ports.TopologySnapshotProvider
	interval time.Duration // poll interval for bootstrap check
	stopCh   chan struct{}
	wg       sync.WaitGroup

	// Track which ranges have been bootstrapped to avoid re-streaming
	mu           sync.Mutex
	bootstrapped map[string]bool
}

// NewBootstrapCoordinator creates a new bootstrap coordinator.
func NewBootstrapCoordinator(
	nodeID string,
	eng ports.StorageEngine,
	connProv ports.ConnProvider,
	topo ports.TopologySnapshotProvider,
) *BootstrapCoordinator {
	return &BootstrapCoordinator{
		nodeID:       nodeID,
		engine:       eng,
		connProv:     connProv,
		topo:         topo,
		interval:     10 * time.Second,
		stopCh:       make(chan struct{}),
		bootstrapped: make(map[string]bool),
	}
}

// Start begins the background bootstrap loop.
func (bc *BootstrapCoordinator) Start() {
	bc.wg.Add(1)
	go bc.run()
}

// Stop shuts down the bootstrap coordinator.
func (bc *BootstrapCoordinator) Stop() {
	close(bc.stopCh)
	bc.wg.Wait()
}

func (bc *BootstrapCoordinator) run() {
	defer bc.wg.Done()

	// Short initial delay to let topology load
	select {
	case <-time.After(5 * time.Second):
	case <-bc.stopCh:
		return
	}

	ticker := time.NewTicker(bc.interval)
	defer ticker.Stop()

	for {
		bc.checkAndBootstrap()

		select {
		case <-bc.stopCh:
			return
		case <-ticker.C:
		}
	}
}

func (bc *BootstrapCoordinator) checkAndBootstrap() {
	snap := bc.topo.GetTopologySnapshot()
	if snap == nil {
		return
	}

	// Check if this node is JOINING
	var thisNode *pb.NodeDescriptor
	for _, n := range snap.Nodes {
		if n.NodeId == bc.nodeID {
			thisNode = n
			break
		}
	}
	if thisNode == nil || thisNode.State != pb.NodeState_NODE_STATE_JOINING {
		return // not JOINING, nothing to do
	}

	// Find ranges where this node is an owner (current or next)
	for _, rng := range snap.Ranges {
		if !bc.isOwnerOf(rng) {
			continue
		}

		bc.mu.Lock()
		already := bc.bootstrapped[rng.RangeId]
		bc.mu.Unlock()
		if already {
			continue
		}

		// Find a source node (another owner that is NORMAL, not us)
		sourceNode := bc.findSourceNode(rng, snap)
		if sourceNode == "" {
			logger.Warnw("bootstrap: no source node for range", "range", rng.RangeId)
			continue
		}

		logger.Infow("bootstrap: streaming range from source",
			"range", rng.RangeId, "source", sourceNode,
			"start_token", rng.StartTokenExclusive,
			"end_token", rng.EndTokenInclusive)

		if err := bc.streamRange(rng, sourceNode); err != nil {
			logger.Errorw("bootstrap: stream failed",
				"range", rng.RangeId, "source", sourceNode, "error", err)
			continue
		}

		bc.mu.Lock()
		bc.bootstrapped[rng.RangeId] = true
		bc.mu.Unlock()

		logger.Infow("bootstrap: range ready", "range", rng.RangeId)
	}
}

func (bc *BootstrapCoordinator) isOwnerOf(rng *pb.RangePlan) bool {
	for _, owner := range rng.OwnersCurrent {
		if owner == bc.nodeID {
			return true
		}
	}
	for _, owner := range rng.OwnersNext {
		if owner == bc.nodeID {
			return true
		}
	}
	return false
}

func (bc *BootstrapCoordinator) findSourceNode(rng *pb.RangePlan, snap *pb.TopologySnapshot) string {
	// Build map of NORMAL nodes
	normalNodes := make(map[string]bool)
	for _, n := range snap.Nodes {
		if n.State == pb.NodeState_NODE_STATE_NORMAL {
			normalNodes[n.NodeId] = true
		}
	}

	// Pick the first current owner that is NORMAL and not this node
	for _, owner := range rng.OwnersCurrent {
		if owner != bc.nodeID && normalNodes[owner] {
			return owner
		}
	}
	return ""
}

func (bc *BootstrapCoordinator) streamRange(rng *pb.RangePlan, sourceNode string) error {
	conn, err := bc.connProv.GetConn(sourceNode)
	if err != nil {
		return fmt.Errorf("connect to %s: %w", sourceNode, err)
	}

	client := pb.NewStreamServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	stream, err := client.StreamRange(ctx, &pb.StreamRangeRequest{
		Bucket:              "", // all buckets in this range
		RangeId:             rng.RangeId,
		Reason:              pb.StreamReason_STREAM_REASON_BOOTSTRAP,
		StartTokenExclusive: rng.StartTokenExclusive,
	})
	if err != nil {
		return fmt.Errorf("open stream: %w", err)
	}

	applied := 0
	skipped := 0

	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("recv: %w (applied=%d, skipped=%d)", err, applied, skipped)
		}

		batch := resp.GetBatch()
		if batch == nil {
			if errMsg := resp.GetError(); errMsg != nil {
				return fmt.Errorf("stream error: %s", errMsg.Message)
			}
			continue
		}

		// Apply records using LWW — engine.Put handles version comparison
		for _, rec := range batch.Records {
			ok, putErr := bc.engine.Put(
				rec.Key.ObjectKey,
				rec.Value,
				rec.Version,
				rec.ValueHash,
				rec.ValueCrc32,
				rec.IsTombstone,
			)
			if putErr != nil {
				logger.Warnw("bootstrap: put failed",
					"key", rec.Key.ObjectKey, "error", putErr)
				continue
			}
			if ok {
				applied++
			} else {
				skipped++ // local version was newer
			}
		}
	}

	logger.Infow("bootstrap: stream complete",
		"range", rng.RangeId, "applied", applied, "skipped", skipped)
	return nil
}
