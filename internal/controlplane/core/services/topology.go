package services

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/controlplane/core/domain"
	"github.com/anthanhphan/umbral/internal/controlplane/core/ports"
	"github.com/anthanhphan/umbral/pkg/hash"
)

type TopologyService struct {
	consensus ports.ConsensusProvider
	reader    ports.StateReader
}

func NewTopologyService(consensus ports.ConsensusProvider, reader ports.StateReader) *TopologyService {
	return &TopologyService{
		consensus: consensus,
		reader:    reader,
	}
}

func (s *TopologyService) JoinNode(ctx context.Context, nodeID, address string, numTokens uint32) (uint64, error) {
	if nodeID == "" {
		return 0, status.Error(codes.InvalidArgument, "node_id required")
	}
	if address == "" {
		return 0, status.Error(codes.InvalidArgument, "address required")
	}

	if numTokens == 0 {
		numTokens = 256
	}

	tokens := generateTokens(nodeID, int(numTokens))

	data, err := domain.MarshalCommand(domain.CmdJoinNode, domain.JoinNodeData{
		Node: &pb.NodeDescriptor{
			NodeId:  nodeID,
			Address: address,
			Tokens:  tokens,
		},
	})
	if err != nil {
		return 0, status.Errorf(codes.Internal, "marshal: %v", err)
	}

	result, err := s.consensus.Apply(data, constants.ApplyTimeout)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "apply: %v", err)
	}

	switch v := result.(type) {
	case uint64:
		return v, nil
	case error:
		return 0, status.Errorf(codes.Internal, "%v", v)
	default:
		return 0, status.Errorf(codes.Internal, "unexpected: %T", result)
	}
}

func (s *TopologyService) DecommissionNode(ctx context.Context, nodeID string) (uint64, error) {
	if nodeID == "" {
		return 0, status.Error(codes.InvalidArgument, "node_id required")
	}

	data, err := domain.MarshalCommand(domain.CmdDecommissionNode, domain.DecommissionNodeData{
		NodeID: nodeID,
	})
	if err != nil {
		return 0, status.Errorf(codes.Internal, "marshal: %v", err)
	}

	result, err := s.consensus.Apply(data, constants.ApplyTimeout)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "apply: %v", err)
	}

	switch v := result.(type) {
	case uint64:
		return v, nil
	case error:
		return 0, status.Errorf(codes.Internal, "%v", v)
	default:
		return 0, status.Errorf(codes.Internal, "unexpected: %T", result)
	}
}

func (s *TopologyService) PullTopology(ctx context.Context, sinceVersion uint64) (*pb.PullTopologyResponse, error) {
	currentVer := s.reader.GetTopologyVersion()

	if sinceVersion >= currentVer {
		return &pb.PullTopologyResponse{
			Snapshot: &pb.TopologySnapshot{TopologyVersion: currentVer},
		}, nil
	}

	return &pb.PullTopologyResponse{
		Snapshot: s.reader.GetTopologySnapshot(),
	}, nil
}

func (s *TopologyService) MarkRangeReady(ctx context.Context, nodeID, rangeID string) (uint64, error) {
	if nodeID == "" || rangeID == "" {
		return 0, status.Error(codes.InvalidArgument, "node_id and range_id required")
	}

	data, err := domain.MarshalCommand(domain.CmdMarkRangeReady, domain.MarkRangeReadyData{
		NodeID:  nodeID,
		RangeID: rangeID,
	})
	if err != nil {
		return 0, status.Errorf(codes.Internal, "marshal: %v", err)
	}

	result, err := s.consensus.Apply(data, constants.ApplyTimeout)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "apply: %v", err)
	}

	switch v := result.(type) {
	case uint64:
		return v, nil
	case error:
		return 0, status.Errorf(codes.Internal, "%v", v)
	default:
		return 0, status.Errorf(codes.Internal, "unexpected: %T", result)
	}
}

// generateTokens creates deterministic vnode tokens for a node using Murmur3.
func generateTokens(nodeID string, count int) []uint64 {
	tokens := make([]uint64, count)
	for i := 0; i < count; i++ {
		tokens[i] = hash.Murmur3Token(nodeID, i)
	}
	return tokens
}

// FinalizeAllMovingRanges transitions all MOVING ranges to STABLE, setting
// OwnersCurrent = OwnersNext. This is used after bulk node registration
// (initial cluster bootstrap) when there is no data to migrate.
func (s *TopologyService) FinalizeAllMovingRanges(ctx context.Context) (int, error) {
	snap := s.reader.GetTopologySnapshot()
	if snap == nil {
		return 0, nil
	}

	finalized := 0
	for _, rng := range snap.Ranges {
		if rng.State != pb.RangeState_RANGE_STATE_MOVING {
			continue
		}

		data, err := domain.MarshalCommand(domain.CmdFinalizeMove, domain.FinalizeMoveData{
			RangeID: rng.RangeId,
		})
		if err != nil {
			return finalized, status.Errorf(codes.Internal, "marshal finalize: %v", err)
		}
		if _, err := s.consensus.Apply(data, constants.ApplyTimeout); err != nil {
			return finalized, status.Errorf(codes.Internal, "apply finalize: %v", err)
		}
		finalized++
	}
	return finalized, nil
}
