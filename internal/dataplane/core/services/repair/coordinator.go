// Package repair also provides a RepairCoordinator that drives periodic
// Merkle-based anti-entropy repair across the cluster.
package repair

import (
	"sync"
	"time"

	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
)

// RepairCoordinator drives periodic Merkle-based anti-entropy repair.
type RepairCoordinator struct {
	nodeID       string
	topology     ports.TopologySnapshotProvider
	schema       ports.SchemaProvider
	resolver     ports.NodeResolver
	interval     time.Duration
	stopCh       chan struct{}
	wg           sync.WaitGroup
	connProvider ports.ConnProvider // shared conn pool (required)

	maxConcurrentRepairs int           // max parallel range repairs (configurable)
	repairPace           time.Duration // delay between range repairs

	mu sync.Mutex
}

// NewRepairCoordinator creates a new RepairCoordinator.
func NewRepairCoordinator(
	nodeID string,
	topology ports.TopologySnapshotProvider,
	schema ports.SchemaProvider,
	resolver ports.NodeResolver,
	interval time.Duration,
) *RepairCoordinator {
	if interval <= 0 {
		interval = 1 * time.Hour
	}
	return &RepairCoordinator{
		nodeID:               nodeID,
		topology:             topology,
		schema:               schema,
		resolver:             resolver,
		interval:             interval,
		stopCh:               make(chan struct{}),
		maxConcurrentRepairs: 2,
		repairPace:           500 * time.Millisecond,
	}
}

// SetConnProvider sets the shared connection pool provider.
// When set, repair uses the coordinator's pool with circuit breakers.
func (rc *RepairCoordinator) SetConnProvider(cp ports.ConnProvider) {
	rc.connProvider = cp
}

// Start begins the background repair loop.
func (rc *RepairCoordinator) Start() {
	rc.wg.Add(1)
	go rc.run()
}

// Stop shuts down the repair coordinator.
func (rc *RepairCoordinator) Stop() {
	close(rc.stopCh)
	rc.wg.Wait()
}

func (rc *RepairCoordinator) run() {
	defer rc.wg.Done()

	// Initial delay to let the cluster stabilize
	select {
	case <-time.After(30 * time.Second):
	case <-rc.stopCh:
		return
	}

	ticker := time.NewTicker(rc.interval)
	defer ticker.Stop()

	for {
		select {
		case <-rc.stopCh:
			return
		case <-ticker.C:
			rc.repairAll()
		}
	}
}
