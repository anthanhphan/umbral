package domain

import pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"

// RoutingInfo contains the resolved replicas and fencing info for a key.
type RoutingInfo struct {
	Replicas        []string // node IDs to replicate to
	RangeID         string
	RangeEpoch      uint64
	TopologyVersion uint64
	RangeState      pb.RangeState
}
