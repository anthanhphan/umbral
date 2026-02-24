package grpc

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/engine"
	dprepair "github.com/anthanhphan/umbral/internal/dataplane/core/services/repair"
	"github.com/anthanhphan/umbral/pkg/hash"
)

// MerkleServiceServer implements the MerkleService gRPC server.
// It uses a dprepair.MerkleCache for efficient incremental tree construction.
type MerkleServiceServer struct {
	pb.UnimplementedMerkleServiceServer
	engine *engine.Engine
	cache  *dprepair.MerkleCache
}

// NewMerkleServiceServer creates a new MerkleServiceServer.
func NewMerkleServiceServer(eng *engine.Engine) *MerkleServiceServer {
	return &MerkleServiceServer{
		engine: eng,
		cache:  dprepair.NewMerkleCache(eng, constants.MerkleCacheTTL),
	}
}

// NotifyWrite should be called after a successful Put to keep the
// Merkle cache incrementally updated (O(1) per write).
func (s *MerkleServiceServer) NotifyWrite(bucket string, token uint64) {
	s.cache.NotifyWrite(bucket, token)
}

func (s *MerkleServiceServer) GetMerkleRoot(ctx context.Context, req *pb.MerkleRootRequest) (*pb.MerkleRootResponse, error) {
	if req.Bucket == "" || req.RangeId == "" {
		return nil, status.Error(codes.InvalidArgument, "bucket and range_id required")
	}

	endToken, err := parseRangeID(req.RangeId)
	if err != nil {
		return nil, err
	}

	startToken := req.StartTokenExclusive

	tree, err := s.cache.GetOrBuild(req.Bucket, req.RangeId, startToken, endToken)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "build merkle: %v", err)
	}

	return &pb.MerkleRootResponse{RootHash: tree.RootHash()}, nil
}

func (s *MerkleServiceServer) GetMerkleSubtree(ctx context.Context, req *pb.MerkleSubtreeRequest) (*pb.MerkleSubtreeResponse, error) {
	if req.Bucket == "" || req.RangeId == "" {
		return nil, status.Error(codes.InvalidArgument, "bucket and range_id required")
	}

	endToken, err := parseRangeID(req.RangeId)
	if err != nil {
		return nil, err
	}

	// Parse start token from the request.
	startToken := req.SubrangeStartExclusive

	tree, err := s.cache.GetOrBuild(req.Bucket, req.RangeId, startToken, endToken)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "build merkle subtree: %v", err)
	}

	level := int(req.Level)
	if level <= 0 {
		level = 1
	}

	hashes := tree.ChildHashesAtLevel(level)
	return &pb.MerkleSubtreeResponse{ChildHashes: hashes}, nil
}

func (s *MerkleServiceServer) GetLeafDigests(ctx context.Context, req *pb.LeafDigestRequest) (*pb.LeafDigestResponse, error) {
	tokenFn := func(key string) uint64 {
		return hash.HashKey(req.Bucket, key)
	}

	records, err := s.engine.ScanRange(req.LeafStartExclusive, req.LeafEndInclusive, tokenFn)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "scan leaf range: %v", err)
	}

	entries := make([]*pb.LeafDigestEntry, 0, len(records))
	for _, rec := range records {
		entries = append(entries, &pb.LeafDigestEntry{
			ObjectKey:   rec.Key,
			Version:     rec.Version,
			ValueHash:   rec.ValueHash,
			IsTombstone: rec.Tombstone,
		})
	}

	return &pb.LeafDigestResponse{Entries: entries}, nil
}
