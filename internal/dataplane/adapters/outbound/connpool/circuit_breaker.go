// Package connpool implements connection management for the Data Plane.
// circuit_breaker.go provides a per-node circuit breaker to prevent
// cascading failures when replicas become slow or unresponsive.
//
// States:
//
//	CLOSED   → healthy, requests flow normally
//	OPEN     → tripped, requests fail-fast without attempting
//	HALF_OPEN → probing, one request allowed through to test recovery
//
// Uses a sliding time window for failure tracking (not consecutive counts),
// inspired by DynamoDB's adaptive request routing and CockroachDB's
// circuit breaker for replica connections.
package connpool

import (
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"
)

// CBState represents the circuit breaker state.
type CBState int

const (
	CBClosed   CBState = iota // healthy
	CBOpen                    // tripped — fail fast
	CBHalfOpen                // probing — allow one request
)

// String returns a human-readable state name.
func (s CBState) String() string {
	switch s {
	case CBClosed:
		return "CLOSED"
	case CBOpen:
		return "OPEN"
	case CBHalfOpen:
		return "HALF_OPEN"
	default:
		return "UNKNOWN"
	}
}

// CircuitBreakerConfig holds configurable parameters for the circuit breaker.
type CircuitBreakerConfig struct {
	MaxFailures  int           // failures within window to trip
	Window       time.Duration // sliding window for failure tracking
	ResetTimeout time.Duration // time in OPEN before probing (HALF_OPEN)
}

// CircuitBreaker tracks failures per remote node using a sliding time window
// and short-circuits calls to unresponsive nodes.
type CircuitBreaker struct {
	mu            sync.Mutex
	nodeID        string // for logging
	state         CBState
	probeInFlight bool          // true while a HALF_OPEN probe request is in progress
	failures      []time.Time   // timestamps of failures within window
	maxFailures   int           // failures in window to trip
	window        time.Duration // sliding window duration
	resetTimeout  time.Duration // time before OPEN → HALF_OPEN
	lastFailure   time.Time
}

// NewCircuitBreaker creates a circuit breaker with default settings.
// maxFailures: failures within window before opening. resetTimeout: time before
// allowing a probe request.
func NewCircuitBreaker(nodeID string, maxFailures int, resetTimeout time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		nodeID:       nodeID,
		state:        CBClosed,
		maxFailures:  maxFailures,
		window:       60 * time.Second, // default: 60s sliding window
		resetTimeout: resetTimeout,
		failures:     make([]time.Time, 0, maxFailures),
	}
}

// NewCircuitBreakerWithConfig creates a circuit breaker with custom config.
func NewCircuitBreakerWithConfig(nodeID string, cfg CircuitBreakerConfig) *CircuitBreaker {
	if cfg.Window <= 0 {
		cfg.Window = 60 * time.Second
	}
	if cfg.MaxFailures <= 0 {
		cfg.MaxFailures = 5
	}
	if cfg.ResetTimeout <= 0 {
		cfg.ResetTimeout = 30 * time.Second
	}
	return &CircuitBreaker{
		nodeID:       nodeID,
		state:        CBClosed,
		maxFailures:  cfg.MaxFailures,
		window:       cfg.Window,
		resetTimeout: cfg.ResetTimeout,
		failures:     make([]time.Time, 0, cfg.MaxFailures),
	}
}

// Allow reports whether a request should be attempted.
// Returns true if the circuit is CLOSED or transitioning to HALF_OPEN.
// In HALF_OPEN, only ONE probe request is allowed through at a time.
// RecordSuccess closes the circuit, RecordFailure re-opens it.
func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case CBClosed:
		return true
	case CBOpen:
		if time.Since(cb.lastFailure) >= cb.resetTimeout {
			cb.state = CBHalfOpen
			cb.probeInFlight = true
			logger.Infow("circuit-breaker: OPEN→HALF_OPEN (probing)", "node", cb.nodeID)
			return true // allow single probe
		}
		return false
	case CBHalfOpen:
		// Only one probe is allowed at a time; block others until the
		// in-flight probe calls RecordSuccess or RecordFailure.
		if !cb.probeInFlight {
			cb.probeInFlight = true
			return true
		}
		return false
	}
	return true
}

// RecordSuccess resets the circuit breaker to CLOSED.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state != CBClosed {
		logger.Infow("circuit-breaker: →CLOSED (recovered)", "node", cb.nodeID, "from", cb.state.String())
	}
	cb.state = CBClosed
	cb.probeInFlight = false
	cb.failures = cb.failures[:0] // clear window
}

// RecordFailure adds a failure timestamp and opens the circuit
// if maxFailures is reached within the sliding window.
func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := time.Now()
	cb.lastFailure = now
	cb.failures = append(cb.failures, now)

	// Evict failures outside the window
	cutoff := now.Add(-cb.window)
	start := 0
	for start < len(cb.failures) && cb.failures[start].Before(cutoff) {
		start++
	}
	if start > 0 {
		// Copy to release old backing array memory
		remaining := make([]time.Time, len(cb.failures)-start)
		copy(remaining, cb.failures[start:])
		cb.failures = remaining
	}

	prev := cb.state
	if cb.state == CBHalfOpen || len(cb.failures) >= cb.maxFailures {
		cb.state = CBOpen
		cb.probeInFlight = false
		if prev != CBOpen {
			logger.Warnw("circuit-breaker: →OPEN (tripped)",
				"node", cb.nodeID, "from", prev.String(),
				"failures_in_window", len(cb.failures), "window", cb.window)
		}
	}
}

// State returns the current circuit breaker state.
func (cb *CircuitBreaker) State() CBState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}
