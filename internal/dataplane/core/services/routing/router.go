// Package routing provides token-based replica routing for the Data Plane.
// It uses the consistent hash ring + topology to determine which replicas
// should handle requests for a given key, with MOVING range awareness.
package routing

import (
	"fmt"
	"sync/atomic"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/core/domain"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
	"github.com/anthanhphan/umbral/pkg/hash"
)

// RoutingInfo contains the resolved replicas and fencing info for a key.

// routerState holds the immutable snapshot of routing information.
// It is swapped atomically during topology updates.
type routerState struct {
	ring         *hash.Ring
	topology     *pb.TopologySnapshot
	rangeIndex   map[string]*pb.RangePlan // O(1) range lookup
	joiningNodes map[string]bool          // precomputed: JOINING nodes to exclude from reads
}

// Router resolves keys to replica sets using the ring and topology.
type Router struct {
	state  atomic.Value // holds *routerState
	scorer ports.HealthScorer
}

// NewRouter creates a new Router.
func NewRouter(scorer ports.HealthScorer) *Router {
	r := &Router{
		scorer: scorer,
	}
	r.state.Store(&routerState{
		ring:         hash.NewRing(),
		rangeIndex:   make(map[string]*pb.RangePlan),
		joiningNodes: make(map[string]bool),
	})
	return r
}

// UpdateTopology replaces the topology snapshot and rebuilds the ring.
// This operation is lock-free for readers.
func (r *Router) UpdateTopology(snap *pb.TopologySnapshot) {
	oldState := r.state.Load().(*routerState)

	// Skip rebuild if version hasn't changed
	if oldState.topology != nil && snap.TopologyVersion <= oldState.topology.TopologyVersion {
		return
	}

	newState := &routerState{
		topology:     snap,
		rangeIndex:   make(map[string]*pb.RangePlan, len(snap.Ranges)),
		joiningNodes: make(map[string]bool),
		ring:         hash.NewRing(),
	}

	// Build range index for O(1) lookup
	for _, rng := range snap.Ranges {
		newState.rangeIndex[rng.RangeId] = rng
	}

	// Precompute joining nodes set for read filtering
	for _, n := range snap.Nodes {
		if n.State == pb.NodeState_NODE_STATE_JOINING {
			newState.joiningNodes[n.NodeId] = true
		}
	}

	// Rebuild ring from node tokens
	for _, n := range snap.Nodes {
		if n.State == pb.NodeState_NODE_STATE_LEFT {
			continue
		}
		newState.ring.AddNode(hash.NodeInfo{
			NodeID: n.NodeId,
			Tokens: n.Tokens,
		})
	}

	r.state.Store(newState)
}

// ResolveKey determines the replica set for a given key.
// When forRead is true, JOINING nodes are excluded (they may not have data yet).
// When forRead is false (writes), JOINING nodes are kept so they receive data during bootstrap.
// This operation is entirely lock-free.
func (r *Router) ResolveKey(bucket, objectKey string, rf int, forRead ...bool) (*domain.RoutingInfo, error) {
	state := r.state.Load().(*routerState)

	if state.topology == nil {
		return nil, fmt.Errorf("no topology loaded")
	}

	token := hash.HashKey(bucket, objectKey)

	// Always use SimpleStrategy
	replicas := state.ring.GetReplicasSimple(token, rf)

	if len(replicas) == 0 {
		return nil, fmt.Errorf("no replicas found for token %d", token)
	}

	// Find the range for this token using binary search
	rangeID := ""
	var rangeEpoch uint64
	var rangeState pb.RangeState
	ri, found := state.ring.FindRangeForToken(token)
	if found {
		rangeID = ri.RangeID
		// O(1) range plan lookup via index
		if rng, ok := state.rangeIndex[rangeID]; ok {
			rangeEpoch = rng.RangeEpoch
			rangeState = rng.State
			if rng.State == pb.RangeState_RANGE_STATE_MOVING {
				replicas = unionOwners(rng.OwnersCurrent, rng.OwnersNext, replicas)
			}
		}
	}

	// Filter JOINING nodes for reads using precomputed set
	isRead := len(forRead) > 0 && forRead[0]
	if isRead && len(state.joiningNodes) > 0 {
		filtered := make([]string, 0, len(replicas))
		for _, id := range replicas {
			if !state.joiningNodes[id] {
				filtered = append(filtered, id)
			}
		}
		if len(filtered) > 0 {
			replicas = filtered
		}
		// If all replicas are JOINING, keep original set (best-effort)
	}

	// Sort by health score (best first)
	if r.scorer != nil {
		replicas = r.scorer.SortByScore(replicas)
	}

	return &domain.RoutingInfo{
		Replicas:        replicas,
		RangeID:         rangeID,
		RangeEpoch:      rangeEpoch,
		TopologyVersion: state.topology.TopologyVersion,
		RangeState:      rangeState,
	}, nil
}

// GetTopologyVersion returns the current topology version.
func (r *Router) GetTopologyVersion() uint64 {
	state := r.state.Load().(*routerState)
	if state.topology == nil {
		return 0
	}
	return state.topology.TopologyVersion
}

func unionOwners(current, next, base []string) []string {
	seen := make(map[string]bool)
	var result []string
	for _, id := range base {
		if !seen[id] {
			seen[id] = true
			result = append(result, id)
		}
	}
	for _, id := range current {
		if !seen[id] {
			seen[id] = true
			result = append(result, id)
		}
	}
	for _, id := range next {
		if !seen[id] {
			seen[id] = true
			result = append(result, id)
		}
	}
	return result
}
