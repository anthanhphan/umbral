package grpc

import (
	"context"
	"time"

	"github.com/anthanhphan/gosdk/logger"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/hintstore"
)

// HintServiceServer implements the HintService gRPC server.
type HintServiceServer struct {
	pb.UnimplementedHintServiceServer
	store   *hintstore.HintStore
	nodeID  string
	applyFn func(context.Context, *pb.ObjectRecord) error
}

// NewHintServiceServer creates a new HintServiceServer.
func NewHintServiceServer(store *hintstore.HintStore, nodeID string, applyFn func(context.Context, *pb.ObjectRecord) error) *HintServiceServer {
	return &HintServiceServer{
		store:   store,
		nodeID:  nodeID,
		applyFn: applyFn,
	}
}

func (s *HintServiceServer) DeliverHints(ctx context.Context, req *pb.DeliverHintsRequest) (*pb.DeliverHintsResponse, error) {
	var applied, stale uint32
	now := time.Now()

	for _, hint := range req.Hints {
		// Skip expired hints
		if hint.TtlSeconds > 0 && hint.CreatedUnixMs > 0 {
			created := time.UnixMilli(int64(hint.CreatedUnixMs))
			if now.Sub(created) > time.Duration(hint.TtlSeconds)*time.Second {
				stale++
				continue
			}
		}

		err := s.applyFn(ctx, hint.Record)
		if err != nil {
			logger.Debugw("hint-service: apply failed (likely stale version)",
				"key", hint.Record.GetKey().GetObjectKey(), "error", err)
			stale++
		} else {
			applied++
		}
	}

	return &pb.DeliverHintsResponse{
		Applied:        applied,
		IgnoredAsStale: stale,
	}, nil
}
