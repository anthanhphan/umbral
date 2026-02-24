package sdk

import (
	"bytes"
	"context"
	"fmt"
	"io"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// UploadResult contains the result of a successful file upload.
type UploadResult struct {
	// FileID is the unique identifier assigned to the uploaded file.
	FileID string
	// TotalSizeBytes is the total size of the file in bytes.
	TotalSizeBytes uint64
	// NumChunks is the number of chunks the file was split into.
	NumChunks uint32
}

// Upload streams data from r into the given bucket and returns the assigned file ID.
// The server controls chunk sizing internally. The SDK uses a fixed streaming
// buffer to send raw bytes.
//
//	f, _ := os.Open("photo.jpg")
//	defer f.Close()
//
//	result, err := client.Upload(ctx, "photos", f)
//	fmt.Println("File ID:", result.FileID)
func (c *Client) Upload(ctx context.Context, bucket string, r io.Reader, opts ...UploadOption) (*UploadResult, error) {
	ucfg := uploadConfig{
		consistencyLevel: c.cfg.consistencyLevel,
	}
	for _, o := range opts {
		o(&ucfg)
	}

	const streamBufSize = 256 * 1024 // 256KB streaming buffer (server re-chunks as needed)

	var result *UploadResult
	err := c.pool.do(ctx, func(attemptCtx context.Context, n *node) error {
		// If r is seekable, rewind for retry
		if seeker, ok := r.(io.Seeker); ok {
			if _, err := seeker.Seek(0, io.SeekStart); err != nil {
				return fmt.Errorf("umbral: seek input for retry: %w", err)
			}
		}

		res, uploadErr := doUpload(attemptCtx, n.file, bucket, r, streamBufSize, ucfg)
		if uploadErr != nil {
			return uploadErr
		}
		result = res
		return nil
	})
	return result, err
}

// UploadBytes uploads data from a byte slice into the given bucket.
//
//	result, err := client.UploadBytes(ctx, "photos", imageData)
func (c *Client) UploadBytes(ctx context.Context, bucket string, data []byte, opts ...UploadOption) (*UploadResult, error) {
	return c.Upload(ctx, bucket, bytes.NewReader(data), opts...)
}

// doUpload performs the actual streaming upload to a single node.
func doUpload(ctx context.Context, fileClient pb.FileServiceClient, bucket string, r io.Reader, chunkSize uint32, ucfg uploadConfig) (*UploadResult, error) {
	stream, err := fileClient.Upload(ctx)
	if err != nil {
		return nil, fmt.Errorf("umbral: open upload stream: %w", mapGRPCError(err))
	}

	// 1. Send header (chunk_size_bytes is removed from UploadHeader per Schema changes)
	err = stream.Send(&pb.UploadRequest{
		Msg: &pb.UploadRequest_Header{
			Header: &pb.UploadHeader{
				Bucket:           bucket,
				ConsistencyLevel: ucfg.consistencyLevel.toProto(),
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("umbral: send upload header: %w", mapGRPCError(err))
	}

	// 2. Stream data chunks
	buf := make([]byte, chunkSize)
	for {
		n, readErr := r.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])

			if sendErr := stream.Send(&pb.UploadRequest{
				Msg: &pb.UploadRequest_Data{Data: chunk},
			}); sendErr != nil {
				return nil, fmt.Errorf("umbral: send upload chunk: %w", mapGRPCError(sendErr))
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, fmt.Errorf("umbral: read input: %w", readErr)
		}
	}

	// 3. Close stream and get response
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return nil, fmt.Errorf("umbral: close upload stream: %w", mapGRPCError(err))
	}

	return &UploadResult{
		FileID:         resp.FileId,
		TotalSizeBytes: resp.TotalSizeBytes,
		NumChunks:      resp.NumChunks,
	}, nil
}
