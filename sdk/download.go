package sdk

import (
	"context"
	"errors"
	"fmt"
	"io"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// Download streams the contents of a file from the cluster into w.
// If the selected node fails mid-stream, the download is retried
// from the beginning on the next healthy node.
//
//	out, _ := os.Create("downloaded.jpg")
//	defer out.Close()
//
//	err := client.Download(ctx, "photos", fileID, out)
func (c *Client) Download(ctx context.Context, bucket, fileID string, w io.Writer) error {
	return c.pool.do(ctx, func(attemptCtx context.Context, n *node) error {
		// If w is seekable, rewind for retry (e.g. os.File)
		if seeker, ok := w.(io.Seeker); ok {
			if _, err := seeker.Seek(0, io.SeekStart); err != nil {
				return fmt.Errorf("umbral: seek output for retry: %w", err)
			}
		}

		return doDownload(attemptCtx, n.file, bucket, fileID, w)
	})
}

// DownloadBytes downloads a file into memory and returns the complete
// contents as a byte slice.
//
//	data, err := client.DownloadBytes(ctx, "photos", fileID)
func (c *Client) DownloadBytes(ctx context.Context, bucket, fileID string) ([]byte, error) {
	var buf bytesWriter
	if err := c.Download(ctx, bucket, fileID, &buf); err != nil {
		return nil, err
	}
	return buf.data, nil
}

// doDownload performs the actual streaming download from a single node.
func doDownload(ctx context.Context, fileClient pb.FileServiceClient, bucket, fileID string, w io.Writer) error {
	stream, err := fileClient.Download(ctx, &pb.DownloadRequest{
		Bucket: bucket,
		FileId: fileID,
	})
	if err != nil {
		return fmt.Errorf("umbral: open download stream: %w", mapGRPCError(err))
	}

	for {
		resp, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return nil
		}
		if recvErr != nil {
			return fmt.Errorf("umbral: recv download chunk: %w", mapGRPCError(recvErr))
		}

		if _, writeErr := w.Write(resp.Data); writeErr != nil {
			return fmt.Errorf("umbral: write output: %w", writeErr)
		}
	}
}

// bytesWriter collects written bytes into a single slice.
type bytesWriter struct {
	data []byte
}

func (b *bytesWriter) Write(p []byte) (int, error) {
	b.data = append(b.data, p...)
	return len(p), nil
}
