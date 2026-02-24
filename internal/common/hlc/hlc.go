// Package hlc implements a Hybrid Logical Clock (HLC) for causally ordered timestamps.
// HLC combines a physical wall-clock with a logical counter to provide
// monotonically increasing timestamps even in the face of clock skew.
package hlc

import (
	"sync"
	"time"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// Clock is a Hybrid Logical Clock that provides causally ordered timestamps.
// It is safe for concurrent use.
type Clock struct {
	mu      sync.Mutex
	wallNow func() int64 // injectable for testing
	lastPhy int64
	lastLog int32
	nodeID  string
}

// NewClock creates a new HLC clock for the given node.
func NewClock(nodeID string) *Clock {
	return &Clock{
		wallNow: func() int64 { return time.Now().UnixMilli() },
		nodeID:  nodeID,
	}
}

// NewClockWithSource creates a new HLC clock with a custom time source (for testing).
func NewClockWithSource(nodeID string, wallNow func() int64) *Clock {
	return &Clock{
		wallNow: wallNow,
		nodeID:  nodeID,
	}
}

// Now returns a new HLC timestamp that is guaranteed to be greater than any
// previously returned timestamp from this clock.
func (c *Clock) Now() *pb.HLC {
	c.mu.Lock()
	defer c.mu.Unlock()

	pt := c.wallNow()

	if pt > c.lastPhy {
		c.lastPhy = pt
		c.lastLog = 0
	} else {
		c.lastLog++
	}

	return &pb.HLC{
		PhysicalMs: c.lastPhy,
		Logical:    c.lastLog,
	}
}

// Update merges a received HLC timestamp into this clock, ensuring causality.
// The returned timestamp is guaranteed to be greater than both the local clock
// and the received timestamp.
func (c *Clock) Update(received *pb.HLC) *pb.HLC {
	c.mu.Lock()
	defer c.mu.Unlock()

	pt := c.wallNow()

	switch {
	case pt > c.lastPhy && pt > received.PhysicalMs:
		// Physical clock is ahead of both
		c.lastPhy = pt
		c.lastLog = 0
	case c.lastPhy == received.PhysicalMs:
		// Same physical time, advance logical
		if c.lastLog > received.Logical {
			c.lastLog++
		} else {
			c.lastLog = received.Logical + 1
		}
	case c.lastPhy > received.PhysicalMs:
		// Local is ahead
		c.lastLog++
	default:
		// Received is ahead
		c.lastPhy = received.PhysicalMs
		c.lastLog = received.Logical + 1
	}

	return &pb.HLC{
		PhysicalMs: c.lastPhy,
		Logical:    c.lastLog,
	}
}

// NodeID returns the node identifier for this clock.
func (c *Clock) NodeID() string {
	return c.nodeID
}

// Compare compares two HLC timestamps.
// Returns -1 if a < b, 0 if a == b, 1 if a > b.
func Compare(a, b *pb.HLC) int {
	if a.PhysicalMs < b.PhysicalMs {
		return -1
	}
	if a.PhysicalMs > b.PhysicalMs {
		return 1
	}
	// Same physical time
	if a.Logical < b.Logical {
		return -1
	}
	if a.Logical > b.Logical {
		return 1
	}
	return 0
}

// CompareVersions compares two Version messages using HLC ordering,
// with writer_id as tiebreaker.
// Returns -1 if a < b, 0 if a == b, 1 if a > b.
func CompareVersions(a, b *pb.Version) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}

	cmp := Compare(a.Hlc, b.Hlc)
	if cmp != 0 {
		return cmp
	}

	// Tie-break by writer_id (lexicographic)
	if a.WriterId < b.WriterId {
		return -1
	}
	if a.WriterId > b.WriterId {
		return 1
	}
	return 0
}
