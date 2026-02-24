// StreamHandler implements the internode StreamService gRPC server.
package grpc

import (
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/engine"
	"github.com/anthanhphan/umbral/pkg/hash"
)

// StreamServiceServer implements the internode StreamService.
type StreamServiceServer struct {
	pb.UnimplementedStreamServiceServer
	engine *engine.Engine
	nodeID string
}

// NewStreamServiceServer creates a new StreamServiceServer.
func NewStreamServiceServer(eng *engine.Engine, nodeID string) *StreamServiceServer {
	return &StreamServiceServer{
		engine: eng,
		nodeID: nodeID,
	}
}

func (s *StreamServiceServer) StreamRange(req *pb.StreamRangeRequest, stream pb.StreamService_StreamRangeServer) error {
	endToken, err := parseRangeID(req.RangeId)
	if err != nil {
		return err
	}

	records, err := s.engine.ScanRange(req.StartTokenExclusive, endToken, s.buildTokenFn(req.Bucket))
	if err != nil {
		return status.Errorf(codes.Internal, "scan range: %v", err)
	}

	startIdx := s.findResumeIndex(records, string(req.ResumeToken))
	if startIdx >= len(records) {
		return nil // All records <= resume key
	}

	return s.streamRecordsInBatches(stream, req.Bucket, records[startIdx:])
}

func parseRangeID(rangeID string) (uint64, error) {
	if rangeID == "" {
		return 0, status.Error(codes.InvalidArgument, "range_id required")
	}

	var endToken uint64
	n, err := fmt.Sscanf(rangeID, "range-%d", &endToken)
	if err != nil || n != 1 {
		return 0, status.Errorf(codes.InvalidArgument, "invalid range_id: %s", rangeID)
	}
	return endToken, nil
}

func (s *StreamServiceServer) buildTokenFn(bucket string) func(string) uint64 {
	return func(key string) uint64 {
		return hash.HashKey(bucket, key)
	}
}

func (s *StreamServiceServer) findResumeIndex(records []*engine.Record, resumeKey string) int {
	if resumeKey == "" {
		return 0
	}
	for i, rec := range records {
		if rec.Key > resumeKey {
			return i
		}
	}
	return len(records)
}

func (s *StreamServiceServer) streamRecordsInBatches(stream pb.StreamService_StreamRangeServer, bucket string, records []*engine.Record) error {
	var seq uint64
	batch := make([]*pb.ObjectRecord, 0, constants.StreamBatchSize)

	for _, rec := range records {
		batch = append(batch, &pb.ObjectRecord{
			Key: &pb.KeyRef{
				Bucket:    bucket,
				ObjectKey: rec.Key,
			},
			Version:     rec.Version,
			Value:       rec.Value,
			ValueHash:   rec.ValueHash,
			ValueCrc32:  rec.ValueCRC,
			IsTombstone: rec.Tombstone,
		})

		if len(batch) >= constants.StreamBatchSize {
			seq++
			if err := s.sendBatch(stream, seq, batch, []byte(rec.Key)); err != nil {
				return err
			}
			batch = make([]*pb.ObjectRecord, 0, constants.StreamBatchSize)
		}
	}

	if len(batch) > 0 {
		seq++
		lastKey := batch[len(batch)-1].Key.ObjectKey
		if err := s.sendBatch(stream, seq, batch, []byte(lastKey)); err != nil {
			return err
		}
	}

	return nil
}

func (s *StreamServiceServer) sendBatch(stream pb.StreamService_StreamRangeServer, seq uint64, batch []*pb.ObjectRecord, nextToken []byte) error {
	return stream.Send(&pb.StreamRangeResponse{
		Msg: &pb.StreamRangeResponse_Batch{
			Batch: &pb.StreamBatch{
				Seq:             seq,
				Records:         batch,
				NextResumeToken: nextToken,
			},
		},
	})
}
