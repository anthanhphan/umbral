package sdk

import (
	"context"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// BucketInfo describes an Umbral storage bucket.
type BucketInfo struct {
	Name              string
	ReplicationFactor uint32
	MaxFileSize       uint64
	SchemaVersion     uint64
}

func bucketInfoFromProto(b *pb.BucketDefinition, schemaVersion uint64) *BucketInfo {
	if b == nil {
		return nil
	}
	return &BucketInfo{
		Name:              b.Name,
		ReplicationFactor: b.ReplicationFactor,
		MaxFileSize:       b.MaxFileSize,
		SchemaVersion:     schemaVersion,
	}
}

// WithReplicationFactor sets the replication factor for a new bucket.
func WithReplicationFactor(rf uint32) BucketOption {
	return func(o *BucketOptions) { o.ReplicationFactor = rf }
}

// CreateBucket creates a new storage bucket with the given name.
// The operation is automatically retried on a different node if the first fails.
//
//	info, err := client.CreateBucket(ctx, "photos",
//	    sdk.WithReplicationFactor(3),
//	    sdk.WithMaxFileSize(100 * 1024 * 1024),
//	)
func (c *Client) CreateBucket(ctx context.Context, name string, opts ...BucketOption) (*BucketInfo, error) {
	cfg := BucketOptions{
		ReplicationFactor: 3, // default
	}
	for _, o := range opts {
		o(&cfg)
	}

	var result *BucketInfo
	err := c.pool.do(ctx, func(attemptCtx context.Context, n *node) error {
		resp, err := n.schema.CreateBucket(attemptCtx, &pb.CreateBucketRequest{
			Name:              name,
			ReplicationFactor: cfg.ReplicationFactor,
			MaxFileSize:       cfg.MaxFileSize,
		})
		if err != nil {
			return mapGRPCError(err)
		}
		result = &BucketInfo{
			Name:              name,
			ReplicationFactor: cfg.ReplicationFactor,
			MaxFileSize:       cfg.MaxFileSize,
			SchemaVersion:     resp.SchemaVersion,
		}
		return nil
	})
	return result, err
}

// GetBucket retrieves the definition of an existing bucket.
func (c *Client) GetBucket(ctx context.Context, name string) (*BucketInfo, error) {
	var result *BucketInfo
	err := c.pool.do(ctx, func(attemptCtx context.Context, n *node) error {
		resp, err := n.schema.GetBucket(attemptCtx, &pb.GetBucketRequest{
			Name: name,
		})
		if err != nil {
			return mapGRPCError(err)
		}
		result = bucketInfoFromProto(resp.Bucket, resp.SchemaVersion)
		return nil
	})
	return result, err
}

// DropBucket deletes a bucket by name.
func (c *Client) DropBucket(ctx context.Context, name string) error {
	return c.pool.do(ctx, func(attemptCtx context.Context, n *node) error {
		_, err := n.schema.DropBucket(attemptCtx, &pb.DropBucketRequest{
			Name: name,
		})
		return mapGRPCError(err)
	})
}

// AlterBucket updates a bucket's max file size at runtime.
//
//	err := client.AlterBucket(ctx, "photos", 200 * 1024 * 1024)
func (c *Client) AlterBucket(ctx context.Context, name string, maxFileSize uint64) error {
	return c.pool.do(ctx, func(attemptCtx context.Context, n *node) error {
		_, err := n.schema.AlterBucket(attemptCtx, &pb.AlterBucketRequest{
			Name:        name,
			MaxFileSize: maxFileSize,
		})
		return mapGRPCError(err)
	})
}
