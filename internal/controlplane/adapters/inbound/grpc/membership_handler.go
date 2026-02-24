package grpc

import (
	"context"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/controlplane/core/ports"

	"google.golang.org/grpc"
)

// MembershipHandler implements the MembershipService gRPC server.
type MembershipHandler struct {
	pb.UnimplementedMembershipServiceServer
	useCase   ports.MembershipUseCase
	consensus ports.ConsensusProvider
	pool      *LeaderConnPool
}

// NewMembershipHandler creates a new MembershipHandler.
func NewMembershipHandler(useCase ports.MembershipUseCase, consensus ports.ConsensusProvider, pool *LeaderConnPool) *MembershipHandler {
	return &MembershipHandler{
		useCase:   useCase,
		consensus: consensus,
		pool:      pool,
	}
}

func (h *MembershipHandler) AddVoter(ctx context.Context, req *pb.AddVoterRequest) (*pb.AddVoterResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.AddVoterRequest) (*pb.AddVoterResponse, error) {
			return pb.NewMembershipServiceClient(conn).AddVoter(ctx, req)
		}, req); fwd {
		return resp, err
	}

	err := h.useCase.AddVoter(ctx, req.NodeId, req.RaftAddress)
	if err != nil {
		return nil, err
	}
	return &pb.AddVoterResponse{}, nil
}

func (h *MembershipHandler) RemoveVoter(ctx context.Context, req *pb.RemoveVoterRequest) (*pb.RemoveVoterResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.RemoveVoterRequest) (*pb.RemoveVoterResponse, error) {
			return pb.NewMembershipServiceClient(conn).RemoveVoter(ctx, req)
		}, req); fwd {
		return resp, err
	}

	err := h.useCase.RemoveVoter(ctx, req.NodeId)
	if err != nil {
		return nil, err
	}
	return &pb.RemoveVoterResponse{}, nil
}

func (h *MembershipHandler) ListVoters(ctx context.Context, req *pb.ListVotersRequest) (*pb.ListVotersResponse, error) {
	return h.useCase.ListVoters(ctx)
}

func (h *MembershipHandler) TransferLeadership(ctx context.Context, req *pb.TransferLeadershipRequest) (*pb.TransferLeadershipResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.TransferLeadershipRequest) (*pb.TransferLeadershipResponse, error) {
			return pb.NewMembershipServiceClient(conn).TransferLeadership(ctx, req)
		}, req); fwd {
		return resp, err
	}

	err := h.useCase.TransferLeadership(ctx, req.TargetNodeId)
	if err != nil {
		return nil, err
	}
	return &pb.TransferLeadershipResponse{}, nil
}
