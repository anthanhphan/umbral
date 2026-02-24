package grpc

import (
	"context"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/controlplane/core/ports"

	"google.golang.org/grpc"
)

// SchemaHandler implements the SchemaService gRPC server.
type SchemaHandler struct {
	pb.UnimplementedSchemaServiceServer
	useCase   ports.SchemaUseCase
	consensus ports.ConsensusProvider
	pool      *LeaderConnPool
}

// NewSchemaHandler creates a new SchemaHandler.
func NewSchemaHandler(useCase ports.SchemaUseCase, consensus ports.ConsensusProvider, pool *LeaderConnPool) *SchemaHandler {
	return &SchemaHandler{
		useCase:   useCase,
		consensus: consensus,
		pool:      pool,
	}
}

func (h *SchemaHandler) CreateBucket(ctx context.Context, req *pb.CreateBucketRequest) (*pb.CreateBucketResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.CreateBucketRequest) (*pb.CreateBucketResponse, error) {
			return pb.NewSchemaServiceClient(conn).CreateBucket(ctx, req)
		}, req); fwd {
		return resp, err
	}

	ver, err := h.useCase.CreateBucket(ctx, req.Name, req.ReplicationFactor, req.MaxFileSize)
	if err != nil {
		return nil, err
	}

	return &pb.CreateBucketResponse{SchemaVersion: ver}, nil
}

func (h *SchemaHandler) DropBucket(ctx context.Context, req *pb.DropBucketRequest) (*pb.DropBucketResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.DropBucketRequest) (*pb.DropBucketResponse, error) {
			return pb.NewSchemaServiceClient(conn).DropBucket(ctx, req)
		}, req); fwd {
		return resp, err
	}

	ver, err := h.useCase.DropBucket(ctx, req.Name)
	if err != nil {
		return nil, err
	}

	return &pb.DropBucketResponse{SchemaVersion: ver}, nil
}

func (h *SchemaHandler) AlterBucket(ctx context.Context, req *pb.AlterBucketRequest) (*pb.AlterBucketResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.AlterBucketRequest) (*pb.AlterBucketResponse, error) {
			return pb.NewSchemaServiceClient(conn).AlterBucket(ctx, req)
		}, req); fwd {
		return resp, err
	}

	ver, err := h.useCase.AlterBucket(ctx, req.Name, req.MaxFileSize)
	if err != nil {
		return nil, err
	}

	return &pb.AlterBucketResponse{SchemaVersion: ver}, nil
}

func (h *SchemaHandler) GetBucket(ctx context.Context, req *pb.GetBucketRequest) (*pb.GetBucketResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.GetBucketRequest) (*pb.GetBucketResponse, error) {
			return pb.NewSchemaServiceClient(conn).GetBucket(ctx, req)
		}, req); fwd {
		return resp, err
	}
	return h.useCase.GetBucket(ctx, req.Name)
}

func (h *SchemaHandler) PullSchema(ctx context.Context, req *pb.PullSchemaRequest) (*pb.PullSchemaResponse, error) {
	if resp, fwd, err := forwardToLeader(ctx, h.consensus, h.pool,
		func(conn *grpc.ClientConn, ctx context.Context, req *pb.PullSchemaRequest) (*pb.PullSchemaResponse, error) {
			return pb.NewSchemaServiceClient(conn).PullSchema(ctx, req)
		}, req); fwd {
		return resp, err
	}
	return h.useCase.PullSchema(ctx, req.SinceSchemaVersion)
}
