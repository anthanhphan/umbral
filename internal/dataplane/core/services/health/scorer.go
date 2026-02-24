// Package health provides EWMA-based health scoring for replica selection.
// Coordinators use these scores to prefer faster, less-loaded replicas.
package health

import (
	"math"
	"sync"
	"time"

	"github.com/anthanhphan/umbral/internal/common/constants"
)

// Score represents the health score for a single node.
type Score struct {
	LatencyEWMA  float64
	LastSeen     time.Time
	Overloaded   bool
	DiskPressure bool
	FailureCount int
	Joining      bool // true while node is in JOINING state
}

// Scorer maintains health scores for all known nodes.
type Scorer struct {
	mu     sync.RWMutex
	scores map[string]*Score
	alpha  float64
}

// NewScorer creates a new health scorer.
func NewScorer() *Scorer {
	return &Scorer{
		scores: make(map[string]*Score),
		alpha:  constants.HealthAlpha,
	}
}

// RecordLatency updates the EWMA latency for a node.
func (s *Scorer) RecordLatency(nodeID string, latency time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sc := s.getOrCreate(nodeID)
	ms := float64(latency.Milliseconds())
	if sc.LatencyEWMA == 0 {
		sc.LatencyEWMA = ms
	} else {
		sc.LatencyEWMA = s.alpha*ms + (1-s.alpha)*sc.LatencyEWMA
	}
	sc.LastSeen = time.Now()
	sc.FailureCount = 0
}

// RecordFailure records a failure for a node.
func (s *Scorer) RecordFailure(nodeID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sc := s.getOrCreate(nodeID)
	sc.FailureCount++
}

// UpdateHealth sets health signals from gossip.
func (s *Scorer) UpdateHealth(nodeID string, overloaded, diskPressure bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sc := s.getOrCreate(nodeID)
	sc.Overloaded = overloaded
	sc.DiskPressure = diskPressure
	sc.LastSeen = time.Now()
}

// GetScore returns a composite score for a node (lower is better).
func (s *Scorer) GetScore(nodeID string) float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	sc, ok := s.scores[nodeID]
	if !ok {
		return math.MaxFloat64
	}

	score := sc.LatencyEWMA

	// Penalty for overloaded or disk pressure
	if sc.Overloaded {
		score += 1000
	}
	if sc.DiskPressure {
		score += 500
	}

	// Penalty for recent failures
	score += float64(sc.FailureCount) * 200

	// Penalty if not seen recently
	if time.Since(sc.LastSeen) > constants.DeadThreshold {
		score += 10000
	}

	// Heavy penalty for JOINING nodes — they may not have
	// complete data for reads.
	if sc.Joining {
		score += 5000
	}

	return score
}

// SortByScore sorts node IDs by their health score (best first).
// Pre-computes scores to avoid repeated lock acquisitions during sort.
func (s *Scorer) SortByScore(nodeIDs []string) []string {
	result := make([]string, len(nodeIDs))
	copy(result, nodeIDs)

	// Pre-compute scores (one lock acquisition per node)
	scores := make(map[string]float64, len(result))
	for _, nid := range result {
		scores[nid] = s.GetScore(nid)
	}

	// Simple insertion sort (small N, ~3-8 replicas)
	for i := 1; i < len(result); i++ {
		key := result[i]
		keyScore := scores[key]
		j := i - 1
		for j >= 0 && scores[result[j]] > keyScore {
			result[j+1] = result[j]
			j--
		}
		result[j+1] = key
	}
	return result
}

// IsAlive returns whether a node has been seen recently.
func (s *Scorer) IsAlive(nodeID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	sc, ok := s.scores[nodeID]
	if !ok {
		return false
	}
	return time.Since(sc.LastSeen) < constants.DeadThreshold
}

func (s *Scorer) getOrCreate(nodeID string) *Score {
	sc, ok := s.scores[nodeID]
	if !ok {
		sc = &Score{LastSeen: time.Now()}
		s.scores[nodeID] = sc
	}
	return sc
}
