package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/core/services/replica"
)

// ReplicaHandler implements the internode ReplicaService gRPC server.
type ReplicaHandler struct {
	pb.UnimplementedReplicaServiceServer
	svc *replica.ReplicaService
}

// NewReplicaHandler creates a new ReplicaHandler.
func NewReplicaHandler(svc *replica.ReplicaService) *ReplicaHandler {
	return &ReplicaHandler{svc: svc}
}

func (h *ReplicaHandler) PutObject(ctx context.Context, req *pb.PutObjectRequest) (*pb.PutObjectResponse, error) {
	if req.Fence == nil || req.Record == nil {
		return nil, status.Error(codes.InvalidArgument, "fence and record required")
	}

	applied, err := h.svc.PutObject(ctx, req.Fence, req.Record)
	if err != nil {
		var repErr *replica.ReplicaError
		if errors.As(err, &repErr) {
			return &pb.PutObjectResponse{Error: repErr.PbErr}, nil
		}
		return nil, status.Errorf(codes.Internal, "put: %v", err)
	}

	return &pb.PutObjectResponse{Applied: applied, IgnoredAsStale: !applied}, nil
}

func (h *ReplicaHandler) GetObject(ctx context.Context, req *pb.GetObjectRequest) (*pb.GetObjectResponse, error) {
	if req.Fence == nil || req.Key == nil {
		return nil, status.Error(codes.InvalidArgument, "fence and key required")
	}

	rec, found, err := h.svc.GetObject(ctx, req.Fence, req.Key)
	if err != nil {
		var repErr *replica.ReplicaError
		if errors.As(err, &repErr) {
			return &pb.GetObjectResponse{Error: repErr.PbErr}, nil
		}
		return nil, status.Errorf(codes.Internal, "get: %v", err)
	}
	if !found {
		return &pb.GetObjectResponse{Found: false}, nil
	}
	return &pb.GetObjectResponse{Record: rec, Found: true}, nil
}

func (h *ReplicaHandler) GetDigest(ctx context.Context, req *pb.GetDigestRequest) (*pb.GetDigestResponse, error) {
	if req.Fence == nil || req.Key == nil {
		return nil, status.Error(codes.InvalidArgument, "fence and key required")
	}

	digest, found, err := h.svc.GetDigest(ctx, req.Fence, req.Key)
	if err != nil {
		var repErr *replica.ReplicaError
		if errors.As(err, &repErr) {
			return &pb.GetDigestResponse{Error: repErr.PbErr}, nil
		}
		return nil, status.Errorf(codes.Internal, "get digest: %v", err)
	}
	if !found {
		return &pb.GetDigestResponse{Found: false}, nil
	}
	return &pb.GetDigestResponse{Digest: digest, Found: true}, nil
}
