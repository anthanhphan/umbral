package grpc

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/core/domain"
)

func (s *FileServiceServer) Download(req *pb.DownloadRequest, stream pb.FileService_DownloadServer) error {
	if req.Bucket == "" || req.FileId == "" {
		return status.Error(codes.InvalidArgument, "bucket and file_id required")
	}

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	ks, ok := s.schema.GetBucket(req.Bucket)
	if !ok && s.refresher != nil {
		ks, ok = s.refresher.EnsureBucket(req.Bucket)
	}
	if !ok {
		return status.Errorf(codes.NotFound, "bucket %q not found", req.Bucket)
	}

	rf := int(ks.ReplicationFactor)
	if rf == 0 {
		return status.Error(codes.Internal, "bucket has replication_factor=0")
	}

	manifest, err := s.fetchManifest(ctx, req.Bucket, req.FileId, rf)
	if err != nil {
		return err
	}

	if manifest.State != domain.ManifestCommitted {
		return status.Error(codes.FailedPrecondition, "file not committed")
	}

	return s.streamChunksToClient(ctx, req.Bucket, rf, manifest, stream, cancel)
}

func (s *FileServiceServer) fetchManifest(ctx context.Context, bucket, fileID string, rf int) (*domain.Manifest, error) {
	manifestCL := rf/2 + 1
	manifestKey := fmt.Sprintf("m/%s/%s", bucket, fileID)
	manifestKeyRef := &pb.KeyRef{
		Bucket:    bucket,
		ObjectKey: manifestKey,
		Kind:      pb.ObjectKind_OBJECT_KIND_MANIFEST,
	}

	var readResult *domain.ReadResult
	var lastErr error

	for attempt := 0; attempt < constants.MaxReadRetries; attempt++ {
		manifestInfo, err := s.router.ResolveKey(bucket, manifestKey, rf, true)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "resolve manifest: %v", err)
		}

		readResult, lastErr = s.coord.ReadFromPeers(ctx, manifestKeyRef, manifestInfo, manifestCL)
		if lastErr == nil {
			break
		}

		if attempt < constants.MaxReadRetries-1 {
			continue
		}
		return nil, status.Errorf(codes.Internal, "read manifest: %v", lastErr)
	}

	if readResult == nil || !readResult.Found {
		return nil, status.Error(codes.NotFound, "file not found")
	}

	var manifest domain.Manifest
	if err := json.Unmarshal(readResult.Record.Value, &manifest); err != nil {
		return nil, status.Errorf(codes.Internal, "unmarshal manifest: %v", err)
	}

	return &manifest, nil
}

type chunkRead struct {
	index    uint32
	data     []byte
	checksum uint32
	err      error
}

func (s *FileServiceServer) streamChunksToClient(
	ctx context.Context, bucket string, rf int,
	manifest *domain.Manifest, stream pb.FileService_DownloadServer, cancel context.CancelFunc,
) error {
	jobCh := make(chan domain.ChunkDescriptor, constants.MaxParallelReads)
	resultCh := make(chan chunkRead, constants.MaxParallelReads*2)

	var workerWg sync.WaitGroup
	for w := 0; w < constants.MaxParallelReads; w++ {
		workerWg.Add(1)
		go s.chunkWorker(ctx, bucket, rf, jobCh, resultCh, &workerWg)
	}

	go func() {
		for _, chunk := range manifest.Chunks {
			jobCh <- chunk
		}
		close(jobCh)
		workerWg.Wait()
		close(resultCh)
	}()

	pending := make(map[uint32]chunkRead)
	nextExpected := uint32(0)
	var firstErr error

	for cr := range resultCh {
		if cr.err != nil {
			if firstErr == nil {
				firstErr = cr.err
				cancel()
			}
			continue
		}
		if firstErr != nil {
			continue
		}
		pending[cr.index] = cr

		for {
			ordered, ok := pending[nextExpected]
			if !ok {
				break
			}
			delete(pending, nextExpected)
			nextExpected++

			// Verification
			actualCRC := crc32.ChecksumIEEE(ordered.data)
			if actualCRC != ordered.checksum {
				firstErr = fmt.Errorf("chunk %d CRC mismatch: %d != %d", ordered.index, actualCRC, ordered.checksum)
				cancel()
				break
			}

			if err := stream.Send(&pb.DownloadResponse{Data: ordered.data}); err != nil {
				firstErr = err
				cancel()
				break
			}
		}
	}

	if firstErr != nil {
		return status.Errorf(codes.Internal, "%v", firstErr)
	}
	return nil
}

func (s *FileServiceServer) chunkWorker(
	ctx context.Context, bucket string, rf int,
	jobCh <-chan domain.ChunkDescriptor, resultCh chan<- chunkRead, wg *sync.WaitGroup,
) {
	defer wg.Done()
	chunkCL := 1

	for chunk := range jobCh {
		chunkKeyRef := &pb.KeyRef{
			Bucket:    bucket,
			ObjectKey: chunk.Key,
			Kind:      pb.ObjectKind_OBJECT_KIND_CHUNK,
		}

		var chunkResult *domain.ReadResult
		var lastErr error

		for attempt := 0; attempt < constants.MaxReadRetries; attempt++ {
			chunkInfo, err := s.router.ResolveKey(bucket, chunk.Key, rf, true)
			if err != nil {
				lastErr = fmt.Errorf("resolve chunk %d: %w", chunk.Index, err)
				continue
			}
			chunkResult, lastErr = s.coord.ReadFromPeers(ctx, chunkKeyRef, chunkInfo, chunkCL)
			if lastErr == nil {
				break
			}
		}

		if lastErr != nil {
			resultCh <- chunkRead{index: chunk.Index, err: fmt.Errorf("read chunk %d: %w", chunk.Index, lastErr)}
			continue
		}
		if !chunkResult.Found {
			resultCh <- chunkRead{index: chunk.Index, err: fmt.Errorf("chunk %d missing", chunk.Index)}
			continue
		}

		resultCh <- chunkRead{
			index:    chunk.Index,
			data:     chunkResult.Record.Value,
			checksum: chunk.Checksum,
		}
	}
}
