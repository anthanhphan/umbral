// Package hash provides consistent hashing ring for token-based partitioning.
// It implements vnode placement and replica selection with SimpleStrategy.
package hash

import (
	"fmt"
	"sort"

	"github.com/anthanhphan/umbral/pkg/murmur3"
)

// TokenInfo represents a single vnode token and its owner.
type TokenInfo struct {
	Token  uint64
	NodeID string
}

// NodeInfo describes a node in the cluster.
type NodeInfo struct {
	NodeID string
	Tokens []uint64
}

// RangeInfo describes a token range on the ring.
type RangeInfo struct {
	RangeID             string
	StartTokenExclusive uint64 // (start, end]
	EndTokenInclusive   uint64
	PrimaryNode         string
}

// Ring is a consistent hash ring using virtual nodes (vnodes).
// It is NOT thread-safe; callers must synchronize external access or
// replace the ring atomically (copy-on-write).
type Ring struct {
	tokens []TokenInfo          // sorted by Token
	nodes  map[string]*NodeInfo // nodeID -> info
	byNode map[string][]uint64  // nodeID -> sorted tokens
}

// NewRing creates an empty ring.
func NewRing() *Ring {
	return &Ring{
		nodes:  make(map[string]*NodeInfo),
		byNode: make(map[string][]uint64),
	}
}

// AddNode adds a node with its tokens to the ring.
func (r *Ring) AddNode(info NodeInfo) {
	r.nodes[info.NodeID] = &info
	r.byNode[info.NodeID] = info.Tokens
	for _, t := range info.Tokens {
		r.tokens = append(r.tokens, TokenInfo{Token: t, NodeID: info.NodeID})
	}
	sort.Slice(r.tokens, func(i, j int) bool {
		return r.tokens[i].Token < r.tokens[j].Token
	})
}

// RemoveNode removes a node and its tokens from the ring.
func (r *Ring) RemoveNode(nodeID string) {
	delete(r.nodes, nodeID)
	delete(r.byNode, nodeID)
	filtered := r.tokens[:0]
	for _, t := range r.tokens {
		if t.NodeID != nodeID {
			filtered = append(filtered, t)
		}
	}
	r.tokens = filtered
}

// TokenCount returns the total number of tokens on the ring.
func (r *Ring) TokenCount() int {
	return len(r.tokens)
}

// Nodes returns all node infos.
func (r *Ring) Nodes() map[string]*NodeInfo {
	return r.nodes
}

// HashKey hashes a key to a token on the ring using Murmur3,
// matching Cassandra's Murmur3Partitioner for consistent key distribution.
func HashKey(bucket, objectKey string) uint64 {
	data := []byte(bucket + ":" + objectKey)
	h1, _ := murmur3.Sum128(data)
	return h1
}

// Murmur3Token generates a deterministic vnode token from a node ID and index.
// Used during JoinNode to assign vnode positions on the ring.
func Murmur3Token(nodeID string, vnodeIndex int) uint64 {
	data := []byte(fmt.Sprintf("%s:vnode:%d", nodeID, vnodeIndex))
	h1, _ := murmur3.Sum128(data)
	return h1
}

// GetPrimaryNode finds the node that owns the token range containing the given token.
// It walks clockwise from the token to find the first token >= the given token.
func (r *Ring) GetPrimaryNode(token uint64) (TokenInfo, bool) {
	if len(r.tokens) == 0 {
		return TokenInfo{}, false
	}
	idx := sort.Search(len(r.tokens), func(i int) bool {
		return r.tokens[i].Token >= token
	})
	if idx == len(r.tokens) {
		idx = 0 // wrap around
	}
	return r.tokens[idx], true
}

// GetReplicasSimple returns RF distinct nodes by walking clockwise from the token.
// This implements SimpleStrategy.
func (r *Ring) GetReplicasSimple(token uint64, rf int) []string {
	if len(r.tokens) == 0 || rf <= 0 {
		return nil
	}

	// Find starting position
	idx := sort.Search(len(r.tokens), func(i int) bool {
		return r.tokens[i].Token >= token
	})
	if idx == len(r.tokens) {
		idx = 0
	}

	seen := make(map[string]bool)
	var replicas []string

	for i := 0; i < len(r.tokens) && len(replicas) < rf; i++ {
		pos := (idx + i) % len(r.tokens)
		nodeID := r.tokens[pos].NodeID
		if !seen[nodeID] {
			seen[nodeID] = true
			replicas = append(replicas, nodeID)
		}
	}
	return replicas
}

// GetAllRanges computes all ranges from the current set of tokens.
// Each range is (prevToken, token] and is owned by the token's node.
func (r *Ring) GetAllRanges() []RangeInfo {
	if len(r.tokens) == 0 {
		return nil
	}

	ranges := make([]RangeInfo, len(r.tokens))
	for i, t := range r.tokens {
		var start uint64
		if i == 0 {
			start = r.tokens[len(r.tokens)-1].Token // wrap around
		} else {
			start = r.tokens[i-1].Token
		}
		ranges[i] = RangeInfo{
			RangeID:             fmt.Sprintf("range-%d", t.Token),
			StartTokenExclusive: start,
			EndTokenInclusive:   t.Token,
			PrimaryNode:         t.NodeID,
		}
	}
	return ranges
}

// FindRangeForToken returns the range that contains the given token.
func (r *Ring) FindRangeForToken(token uint64) (RangeInfo, bool) {
	if len(r.tokens) == 0 {
		return RangeInfo{}, false
	}

	idx := sort.Search(len(r.tokens), func(i int) bool {
		return r.tokens[i].Token >= token
	})
	if idx == len(r.tokens) {
		idx = 0
	}

	var start uint64
	if idx == 0 {
		start = r.tokens[len(r.tokens)-1].Token
	} else {
		start = r.tokens[idx-1].Token
	}

	return RangeInfo{
		RangeID:             fmt.Sprintf("range-%d", r.tokens[idx].Token),
		StartTokenExclusive: start,
		EndTokenInclusive:   r.tokens[idx].Token,
		PrimaryNode:         r.tokens[idx].NodeID,
	}, true
}

// TokenInRange checks if a token falls in the range (startExcl, endIncl].
// Handles wrap-around when startExcl > endIncl.
func TokenInRange(token, startExcl, endIncl uint64) bool {
	if startExcl < endIncl {
		return token > startExcl && token <= endIncl
	}
	// Wrap-around range
	return token > startExcl || token <= endIncl
}
