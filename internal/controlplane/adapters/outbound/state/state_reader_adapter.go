package state

import (
	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// StateReaderAdapter wraps the FSM to implement the StateReader port.
// Since it lives in the same package as FSM, no inter-package indirection needed.
type StateReaderAdapter struct {
	fsm *FSM
}

func NewStateReaderAdapter(fsm *FSM) *StateReaderAdapter {
	return &StateReaderAdapter{fsm: fsm}
}

func (s *StateReaderAdapter) GetTopologyVersion() uint64 {
	return s.fsm.State().GetTopologyVersion()
}

func (s *StateReaderAdapter) GetTopologySnapshot() *pb.TopologySnapshot {
	return s.fsm.State().GetTopologySnapshot()
}

func (s *StateReaderAdapter) GetSchemaVersion() uint64 {
	return s.fsm.State().GetSchemaVersion()
}

func (s *StateReaderAdapter) GetBucket(name string) (*pb.BucketDefinition, bool) {
	return s.fsm.State().GetBucket(name)
}

func (s *StateReaderAdapter) GetAllBuckets() []*pb.BucketDefinition {
	return s.fsm.State().GetAllBuckets()
}

func (s *StateReaderAdapter) CountActiveNodes() int {
	cpState := s.fsm.State()
	cpState.Mu().RLock()
	defer cpState.Mu().RUnlock()
	count := 0
	for _, n := range cpState.Nodes {
		if n.State == pb.NodeState_NODE_STATE_NORMAL {
			count++
		}
	}
	return count
}
