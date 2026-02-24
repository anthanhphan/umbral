package grpc

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"

	"github.com/cespare/xxhash/v2"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/core/domain"
)

func (s *FileServiceServer) Upload(stream pb.FileService_UploadServer) error {
	header, ks, err := s.receiveUploadHeader(stream)
	if err != nil {
		return err
	}

	maxFileSize := ks.MaxFileSize // 0 = unlimited
	fileID := uuid.New().String()
	chunkSize := s.chunkSize // global chunk size from server YAML config

	ctx := stream.Context()
	rf := int(ks.ReplicationFactor)
	if rf == 0 {
		return status.Error(codes.Internal, "bucket has replication_factor=0")
	}

	manifestCL := domain.ResolveCL(header.ConsistencyLevel, rf, rf/2+1)
	chunkCL := domain.ResolveCL(header.ConsistencyLevel, rf, rf/2+1)
	if chunkCL.Required == 0 {
		chunkCL = domain.CLSpec{Required: 1}
	}

	manifestKey := fmt.Sprintf("m/%s/%s", header.Bucket, fileID)
	resolveManifest := func() (*domain.RoutingInfo, error) {
		return s.router.ResolveKey(header.Bucket, manifestKey, rf)
	}

	// 1. Write PENDING manifest
	pendingManifest := domain.Manifest{
		State:     domain.ManifestPending,
		FileID:    fileID,
		Bucket:    header.Bucket,
		ChunkSize: chunkSize,
	}
	if err := s.writeManifest(ctx, pendingManifest, manifestKey, resolveManifest, manifestCL, ks); err != nil {
		return status.Errorf(codes.Internal, "write PENDING manifest: %v", err)
	}

	// 2. Stream and Upload Chunks
	chunks, totalSize, chunkErr := s.streamAndUploadChunks(stream, fileID, header.Bucket, chunkSize, maxFileSize, rf, chunkCL, ks)

	// 3. Write FINAL manifest (COMMITTED or FAILED)
	if chunkErr != nil {
		failedManifest := domain.Manifest{
			State:     domain.ManifestFailed,
			FileID:    fileID,
			Bucket:    header.Bucket,
			ChunkSize: chunkSize,
		}
		_ = s.writeManifest(ctx, failedManifest, manifestKey, resolveManifest, domain.CLSpec{Required: 1}, ks)
		return status.Errorf(codes.Internal, "%v", chunkErr)
	}

	committedManifest := domain.Manifest{
		State:     domain.ManifestCommitted,
		FileID:    fileID,
		Bucket:    header.Bucket,
		ChunkSize: chunkSize,
		Chunks:    chunks,
		TotalSize: totalSize,
		NumChunks: uint32(len(chunks)),
	}

	// Final write needs the version to return
	committedVersion, err := s.writeManifestWithVersion(ctx, committedManifest, manifestKey, resolveManifest, manifestCL, ks)
	if err != nil {
		return status.Errorf(codes.Internal, "write COMMITTED manifest: %v", err)
	}

	return stream.SendAndClose(&pb.UploadResponse{
		FileId:           fileID,
		TotalSizeBytes:   totalSize,
		NumChunks:        uint32(len(chunks)),
		CommittedVersion: committedVersion,
	})
}

func (s *FileServiceServer) receiveUploadHeader(stream pb.FileService_UploadServer) (*pb.UploadHeader, *pb.BucketDefinition, error) {
	firstMsg, err := stream.Recv()
	if err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "recv header: %v", err)
	}

	header := firstMsg.GetHeader()
	if header == nil {
		return nil, nil, status.Error(codes.InvalidArgument, "first message must be header")
	}

	ks, ok := s.schema.GetBucket(header.Bucket)
	if !ok && s.refresher != nil {
		ks, ok = s.refresher.EnsureBucket(header.Bucket)
	}
	if !ok {
		return nil, nil, status.Errorf(codes.NotFound, "bucket %q not found", header.Bucket)
	}

	return header, ks, nil
}

func (s *FileServiceServer) writeManifest(ctx context.Context, manifest domain.Manifest, key string, resolve func() (*domain.RoutingInfo, error), cl domain.CLSpec, ks *pb.BucketDefinition) error {
	_, err := s.writeManifestWithVersion(ctx, manifest, key, resolve, cl, ks)
	return err
}

func (s *FileServiceServer) writeManifestWithVersion(ctx context.Context, manifest domain.Manifest, key string, resolve func() (*domain.RoutingInfo, error), cl domain.CLSpec, ks *pb.BucketDefinition) (*pb.Version, error) {
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return nil, fmt.Errorf("marshal manifest: %w", err)
	}
	version := &pb.Version{Hlc: s.clock.Now(), WriterId: s.nodeID}

	record := &pb.ObjectRecord{
		Key: &pb.KeyRef{
			Bucket:    manifest.Bucket,
			ObjectKey: key,
			Kind:      pb.ObjectKind_OBJECT_KIND_MANIFEST,
		},
		Version:    version,
		Value:      manifestBytes,
		ValueHash:  domain.ComputeValueHash(manifestBytes),
		ValueCrc32: domain.ComputeCRC32(manifestBytes),
	}

	wr, err := s.coord.WriteToPeersWithRetry(ctx, record, resolve, cl, s.buildLateHintOpt(record, ks))
	if err != nil {
		return nil, err
	}
	s.storeHintsForFailures(wr, record, ks)
	return version, nil
}

type chunkJob struct {
	index uint32
	data  []byte
}

type chunkResult struct {
	index uint32
	cd    domain.ChunkDescriptor
	err   error
}

func (s *FileServiceServer) streamAndUploadChunks(
	stream pb.FileService_UploadServer, fileID, bucket string, chunkSize uint32, maxFileSize uint64,
	rf int, chunkCL domain.CLSpec, ks *pb.BucketDefinition,
) ([]domain.ChunkDescriptor, uint64, error) {

	ctx := stream.Context()
	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()

	jobCh := make(chan chunkJob, constants.MaxParallelChunks)
	resultCh := make(chan chunkResult, constants.MaxParallelChunks)

	workerWg := s.spawnChunkWorkers(workCtx, bucket, fileID, constants.MaxParallelChunks, rf, chunkCL, ks, jobCh, resultCh)

	var chunks []domain.ChunkDescriptor
	var totalSize uint64
	var chunkErr error
	var collectWg sync.WaitGroup

	s.collectChunkResults(resultCh, cancelWork, &chunks, &totalSize, &chunkErr, &collectWg)

	streamErr := s.bufferStreamData(workCtx, stream, chunkSize, maxFileSize, jobCh)

	close(jobCh)
	workerWg.Wait()
	close(resultCh)
	collectWg.Wait()

	if streamErr != nil {
		return nil, 0, streamErr
	}
	if chunkErr != nil {
		return nil, 0, chunkErr
	}

	return chunks, totalSize, nil
}

func (s *FileServiceServer) spawnChunkWorkers(
	workCtx context.Context, bucket, fileID string, numWorkers, rf int, chunkCL domain.CLSpec, ks *pb.BucketDefinition,
	jobCh <-chan chunkJob, resultCh chan<- chunkResult,
) *sync.WaitGroup {
	var workerWg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		workerWg.Add(1)
		go func() {
			defer workerWg.Done()
			for job := range jobCh {
				cd, writeErr := s.writeChunk(workCtx, bucket, fileID, job.index, job.data, ks, rf, chunkCL)
				resultCh <- chunkResult{index: job.index, cd: cd, err: writeErr}
			}
		}()
	}
	return &workerWg
}

func (s *FileServiceServer) collectChunkResults(
	resultCh <-chan chunkResult, cancelWork context.CancelFunc,
	outChunks *[]domain.ChunkDescriptor, outTotalSize *uint64, outErr *error, collectWg *sync.WaitGroup,
) {
	collectWg.Add(1)
	go func() {
		defer collectWg.Done()
		pendingResults := make(map[uint32]domain.ChunkDescriptor)
		nextExpected := uint32(0)

		for result := range resultCh {
			if result.err != nil {
				if *outErr == nil {
					*outErr = fmt.Errorf("write chunk %d: %w", result.index, result.err)
					cancelWork()
				}
				continue
			}
			if *outErr != nil {
				continue
			}
			pendingResults[result.index] = result.cd
			for {
				cd, ok := pendingResults[nextExpected]
				if !ok {
					break
				}
				*outChunks = append(*outChunks, cd)
				*outTotalSize += uint64(cd.Size)
				delete(pendingResults, nextExpected)
				nextExpected++
			}
		}

		for {
			cd, ok := pendingResults[nextExpected]
			if !ok {
				break
			}
			*outChunks = append(*outChunks, cd)
			*outTotalSize += uint64(cd.Size)
			delete(pendingResults, nextExpected)
			nextExpected++
		}
	}()
}

func (s *FileServiceServer) bufferStreamData(
	workCtx context.Context, stream pb.FileService_UploadServer, chunkSize uint32, maxFileSize uint64, jobCh chan<- chunkJob,
) error {
	fillBuf := make([]byte, chunkSize)
	fillPos := uint32(0)
	chunkIndex := uint32(0)
	var totalReceived uint64

	for {
		msg, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if workCtx.Err() != nil {
			break
		}
		if recvErr != nil {
			return status.Errorf(codes.Internal, "recv data: %v", recvErr)
		}

		data := msg.GetData()
		if data == nil {
			continue
		}

		totalReceived += uint64(len(data))
		if maxFileSize > 0 && totalReceived > maxFileSize {
			return status.Errorf(codes.ResourceExhausted, "file size %d exceeds bucket max_file_size %d", totalReceived, maxFileSize)
		}

		for len(data) > 0 {
			if workCtx.Err() != nil {
				return workCtx.Err()
			}
			room := chunkSize - fillPos
			n := uint32(len(data))
			if n > room {
				n = room
			}
			copy(fillBuf[fillPos:], data[:n])
			fillPos += n
			data = data[n:]

			if fillPos == chunkSize {
				chunk := make([]byte, chunkSize)
				copy(chunk, fillBuf)
				fillPos = 0
				jobCh <- chunkJob{index: chunkIndex, data: chunk}
				chunkIndex++
			}
		}
	}

	if fillPos > 0 {
		lastChunk := make([]byte, fillPos)
		copy(lastChunk, fillBuf[:fillPos])
		jobCh <- chunkJob{index: chunkIndex, data: lastChunk}
	}

	return nil
}

func (s *FileServiceServer) writeChunk(ctx context.Context, bucket, fileID string, index uint32, data []byte, ks *pb.BucketDefinition, rf int, cl domain.CLSpec) (domain.ChunkDescriptor, error) {
	chunkKey := fmt.Sprintf("c/%s/%s/%d", bucket, fileID, index)
	checksum := crc32.ChecksumIEEE(data)
	valueHash := make([]byte, 8)
	binary.BigEndian.PutUint64(valueHash, xxhash.Sum64(data))

	resolveChunk := func() (*domain.RoutingInfo, error) {
		return s.router.ResolveKey(bucket, chunkKey, rf)
	}

	record := &pb.ObjectRecord{
		Key: &pb.KeyRef{
			Bucket:    bucket,
			ObjectKey: chunkKey,
			Kind:      pb.ObjectKind_OBJECT_KIND_CHUNK,
		},
		Version:    &pb.Version{Hlc: s.clock.Now(), WriterId: s.nodeID},
		Value:      data,
		ValueHash:  valueHash,
		ValueCrc32: checksum,
	}

	wr, err := s.coord.WriteToPeersWithRetry(ctx, record, resolveChunk, cl,
		s.buildLateHintOpt(record, ks))
	if err != nil {
		return domain.ChunkDescriptor{}, err
	}
	s.storeHintsForFailures(wr, record, ks)

	return domain.ChunkDescriptor{
		Index:    index,
		Key:      chunkKey,
		Size:     uint32(len(data)),
		Checksum: checksum,
	}, nil
}
