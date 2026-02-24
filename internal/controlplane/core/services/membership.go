package services

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/controlplane/core/ports"
)

type MembershipService struct {
	consensus ports.ConsensusProvider
}

func NewMembershipService(consensus ports.ConsensusProvider) *MembershipService {
	return &MembershipService{
		consensus: consensus,
	}
}

func (s *MembershipService) AddVoter(ctx context.Context, nodeID, raftAddress string) error {
	if nodeID == "" || raftAddress == "" {
		return status.Error(codes.InvalidArgument, "node_id and raft_address required")
	}

	if err := s.consensus.AddVoter(nodeID, raftAddress); err != nil {
		return status.Errorf(codes.Internal, "add voter: %v", err)
	}
	return nil
}

func (s *MembershipService) RemoveVoter(ctx context.Context, nodeID string) error {
	if nodeID == "" {
		return status.Error(codes.InvalidArgument, "node_id required")
	}

	if err := s.consensus.RemoveVoter(nodeID); err != nil {
		return status.Errorf(codes.Internal, "remove voter: %v", err)
	}
	return nil
}

func (s *MembershipService) ListVoters(ctx context.Context) (*pb.ListVotersResponse, error) {
	votersMap, leaderID, err := s.consensus.GetVoters()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get voters: %v", err)
	}

	voters := make([]*pb.VoterInfo, 0)
	for nodeID, addr := range votersMap {
		voters = append(voters, &pb.VoterInfo{
			NodeId:      nodeID,
			RaftAddress: addr,
			IsLeader:    nodeID == leaderID,
		})
	}

	return &pb.ListVotersResponse{
		Voters:   voters,
		LeaderId: leaderID,
	}, nil
}

func (s *MembershipService) TransferLeadership(ctx context.Context, targetNodeID string) error {
	targetAddr := ""
	if targetNodeID != "" {
		votersMap, _, err := s.consensus.GetVoters()
		if err != nil {
			return status.Errorf(codes.Internal, "get raft config: %v", err)
		}
		addr, ok := votersMap[targetNodeID]
		if !ok {
			return status.Errorf(codes.NotFound, "target node %q not in cluster", targetNodeID)
		}
		targetAddr = addr
	}

	if err := s.consensus.TransferLeadership(targetNodeID, targetAddr); err != nil {
		return status.Errorf(codes.Internal, "transfer leadership: %v", err)
	}
	return nil
}
