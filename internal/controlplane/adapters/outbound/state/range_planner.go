package state

import (
	"fmt"
	"sort"

	"google.golang.org/protobuf/proto"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// tokenEntry pairs a token with its owning node.
type tokenEntry struct {
	token  uint64
	nodeID string
}

// recomputeRanges rebuilds the range plan from all current node tokens.
// Ranges that change ownership become MOVING.
func (f *FSM) recomputeRanges() {
	tokens, activeNodeCount := f.collectActiveTokens()
	if len(tokens) == 0 {
		f.state.Ranges = make(map[string]*pb.RangePlan)
		return
	}

	sort.Slice(tokens, func(i, j int) bool {
		return tokens[i].token < tokens[j].token
	})

	rf := f.determineMaxReplicationFactor(activeNodeCount)
	f.state.Ranges = f.buildNewRanges(tokens, rf)
}

func (f *FSM) collectActiveTokens() ([]tokenEntry, int) {
	var tokens []tokenEntry
	activeNodeCount := 0
	for _, n := range f.state.Nodes {
		if n.State == pb.NodeState_NODE_STATE_LEFT {
			continue
		}
		activeNodeCount++
		for _, t := range n.Tokens {
			tokens = append(tokens, tokenEntry{token: t, nodeID: n.NodeId})
		}
	}
	return tokens, activeNodeCount
}

func (f *FSM) determineMaxReplicationFactor(activeNodeCount int) int {
	rf := 1
	for _, ks := range f.state.Buckets {
		if int(ks.ReplicationFactor) > rf {
			rf = int(ks.ReplicationFactor)
		}
	}
	if rf > activeNodeCount {
		rf = activeNodeCount
	}
	return rf
}

func (f *FSM) buildNewRanges(tokens []tokenEntry, rf int) map[string]*pb.RangePlan {
	newRanges := make(map[string]*pb.RangePlan)
	for i, te := range tokens {
		var start uint64
		if i == 0 {
			start = tokens[len(tokens)-1].token
		} else {
			start = tokens[i-1].token
		}

		rangeID := fmt.Sprintf("range-%d", te.token)
		newOwners := walkRingForReplicas(tokens, i, rf)

		existing, exists := f.state.Ranges[rangeID]
		if exists && !stringSlicesEqual(existing.OwnersCurrent, newOwners) {
			newRanges[rangeID] = &pb.RangePlan{
				RangeId:             rangeID,
				StartTokenExclusive: start,
				EndTokenInclusive:   te.token,
				State:               pb.RangeState_RANGE_STATE_MOVING,
				RangeEpoch:          existing.RangeEpoch + 1,
				OwnersCurrent:       existing.OwnersCurrent,
				OwnersNext:          newOwners,
			}
		} else if exists {
			// Clone to avoid mutating proto visible to snapshot readers.
			cp := proto.Clone(existing).(*pb.RangePlan)
			cp.StartTokenExclusive = start
			cp.EndTokenInclusive = te.token
			newRanges[rangeID] = cp
		} else {
			newRanges[rangeID] = &pb.RangePlan{
				RangeId:             rangeID,
				StartTokenExclusive: start,
				EndTokenInclusive:   te.token,
				State:               pb.RangeState_RANGE_STATE_STABLE,
				RangeEpoch:          1,
				OwnersCurrent:       newOwners,
			}
		}
	}
	return newRanges
}

// walkRingForReplicas walks the sorted token list clockwise from startIdx
// and collects up to rf distinct node IDs. This mirrors hash.Ring.GetReplicasSimple.
func walkRingForReplicas(tokens []tokenEntry, startIdx, rf int) []string {
	// Use inline slice scan instead of map — RF is typically ≤5
	owners := make([]string, 0, rf)
	for j := 0; j < len(tokens) && len(owners) < rf; j++ {
		pos := (startIdx + j) % len(tokens)
		nid := tokens[pos].nodeID
		duplicate := false
		for _, o := range owners {
			if o == nid {
				duplicate = true
				break
			}
		}
		if !duplicate {
			owners = append(owners, nid)
		}
	}
	return owners
}

// doFinalizeMove transitions a MOVING range to STABLE.
func (f *FSM) doFinalizeMove(rangeID string) interface{} {
	rng, ok := f.state.Ranges[rangeID]
	if !ok {
		return fmt.Errorf("range %q not found", rangeID)
	}

	rng.OwnersCurrent = rng.OwnersNext
	rng.OwnersNext = nil
	rng.State = pb.RangeState_RANGE_STATE_STABLE
	rng.RangeEpoch++
	delete(f.state.ReadyRanges, rangeID)

	// Check if any LEAVING nodes can transition to LEFT.
	// Optimized: build leaving set first, then single pass over ranges.
	leavingNodes := make(map[string]*pb.NodeDescriptor)
	for _, n := range f.state.Nodes {
		if n.State == pb.NodeState_NODE_STATE_LEAVING {
			leavingNodes[n.NodeId] = n
		}
	}
	if len(leavingNodes) > 0 {
		// Single pass: check all ranges to see which LEAVING nodes still own something
		stillOwner := make(map[string]bool)
		for _, r := range f.state.Ranges {
			for _, oid := range r.OwnersCurrent {
				if _, isLeaving := leavingNodes[oid]; isLeaving {
					stillOwner[oid] = true
				}
			}
		}
		for nid, node := range leavingNodes {
			if !stillOwner[nid] {
				node.State = pb.NodeState_NODE_STATE_LEFT
			}
		}
	}

	f.state.TopologyVersion++
	return f.state.TopologyVersion
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
