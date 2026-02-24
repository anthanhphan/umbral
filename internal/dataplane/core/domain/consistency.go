// Package domain contains shared domain types for the dataplane.
package domain

import pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"

// CLSpec describes the consistency level requirement for a write.
type CLSpec struct {
	Required int // number of acknowledgments needed
}

// ClMet returns true if the CL is satisfied.
func (cs *CLSpec) ClMet(applied int) bool {
	return applied >= cs.Required
}

// ResolveCL converts a ConsistencyLevel enum to a CLSpec.
// rf is the global replication factor, defaultCL is the bucket-configured default.
func ResolveCL(cl pb.ConsistencyLevel, rf, defaultCL int) CLSpec {
	switch cl {
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_ONE:
		return CLSpec{Required: 1}
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_QUORUM:
		return CLSpec{Required: rf/2 + 1}
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_ALL:
		return CLSpec{Required: rf}
	default:
		// UNSPECIFIED or unsupported: use bucket default or compute QUORUM
		if defaultCL > 0 {
			return CLSpec{Required: defaultCL}
		}
		return CLSpec{Required: rf/2 + 1}
	}
}
