package grpc

import (
	"context"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/controlplane/core/ports"

	"google.golang.org/grpc"
)

// TopologyHandler implements the TopologyService gRPC server.
type TopologyHandler struct {
	pb.UnimplementedTopologyServiceServer
	useCase   ports.TopologyUseCase
	consensus ports.ConsensusProvider
	pool      *LeaderConnPool
}

// NewTopologyHandler creates a new TopologyHandler.
func NewTopologyHandler(useCase ports.TopologyUseCase, consensus ports.ConsensusProvider, pool *LeaderConnPool) *TopologyHandler {
	return &TopologyHandler{
		useCase:   useCase,
		consensus: consensus,
		pool:      pool,
	}
}

func (h *TopologyHandler) JoinNode(ctx context.Context, req *pb.JoinNodeRequest) (*pb.JoinNodeResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.JoinNodeRequest) (*pb.JoinNodeResponse, error) {
			return pb.NewTopologyServiceClient(conn).JoinNode(ctx, req)
		}, req); fwd {
		return resp, err
	}

	ver, err := h.useCase.JoinNode(ctx, req.NodeId, req.Address, req.NumTokens)
	if err != nil {
		return nil, err
	}

	return &pb.JoinNodeResponse{NodeId: req.NodeId, TopologyVersion: ver}, nil
}

func (h *TopologyHandler) DecommissionNode(ctx context.Context, req *pb.DecommissionNodeRequest) (*pb.DecommissionNodeResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.DecommissionNodeRequest) (*pb.DecommissionNodeResponse, error) {
			return pb.NewTopologyServiceClient(conn).DecommissionNode(ctx, req)
		}, req); fwd {
		return resp, err
	}

	ver, err := h.useCase.DecommissionNode(ctx, req.NodeId)
	if err != nil {
		return nil, err
	}

	return &pb.DecommissionNodeResponse{TopologyVersion: ver}, nil
}

func (h *TopologyHandler) PullTopology(ctx context.Context, req *pb.PullTopologyRequest) (*pb.PullTopologyResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.PullTopologyRequest) (*pb.PullTopologyResponse, error) {
			return pb.NewTopologyServiceClient(conn).PullTopology(ctx, req)
		}, req); fwd {
		return resp, err
	}
	return h.useCase.PullTopology(ctx, req.SinceTopologyVersion)
}

func (h *TopologyHandler) MarkRangeReady(ctx context.Context, req *pb.MarkRangeReadyRequest) (*pb.MarkRangeReadyResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.MarkRangeReadyRequest) (*pb.MarkRangeReadyResponse, error) {
			return pb.NewTopologyServiceClient(conn).MarkRangeReady(ctx, req)
		}, req); fwd {
		return resp, err
	}

	ver, err := h.useCase.MarkRangeReady(ctx, req.NodeId, req.RangeId)
	if err != nil {
		return nil, err
	}

	return &pb.MarkRangeReadyResponse{TopologyVersion: ver}, nil
}
