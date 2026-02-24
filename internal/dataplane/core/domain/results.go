package domain

import (
	"sync"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// WriteOption configures optional behavior for WriteToPeers.
type WriteOption func(*WriteOpts)

// WriteOpts holds optional write parameters.
type WriteOpts struct {
	LateHintFn func(nodeID string) // called for late failures after CL is met
}

// WithLateHintFn sets a callback for late replica failures discovered after
// CL is already met. This replaces the old racy pattern of setting LateHintFn
// on WriteResult after the call returns.
func WithLateHintFn(fn func(nodeID string)) WriteOption {
	return func(o *WriteOpts) { o.LateHintFn = fn }
}

// WriteResult contains the result of a quorum write.
type WriteResult struct {
	Mu            sync.Mutex // protects FailedNodes from background drain goroutine
	Applied       int
	Stale         int
	Failed        int
	Errors        []error
	FailedNodes   []string // nodes that failed (for hint creation)
	StaleTopology bool     // true if any replica returned STALE_TOPOLOGY/EPOCH
}

// ReadResult contains the result of a quorum read.
type ReadResult struct {
	Record     *pb.ObjectRecord
	Found      bool
	NeedRepair []string // node IDs that have stale data
}

// IsStaleTopologyError returns true if the replica error indicates
// the coordinator's topology view is stale and needs refresh.
func IsStaleTopologyError(err *pb.ReplicaError) bool {
	if err == nil {
		return false
	}
	switch err.Code {
	case pb.ReplicaErrorCode_REPLICA_ERROR_STALE_TOPOLOGY,
		pb.ReplicaErrorCode_REPLICA_ERROR_STALE_EPOCH,
		pb.ReplicaErrorCode_REPLICA_ERROR_NOT_OWNER:
		return true
	}
	return false
}
