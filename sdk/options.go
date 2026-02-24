package sdk

import (
	"time"

	"google.golang.org/grpc"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// ConsistencyLevel controls the write/read quorum for operations.
type ConsistencyLevel int

const (
	// ConsistencyDefault uses the bucket's default consistency level.
	ConsistencyDefault ConsistencyLevel = iota
	// ConsistencyOne requires acknowledgement from a single replica.
	ConsistencyOne
	// ConsistencyQuorum requires acknowledgement from a majority of replicas.
	ConsistencyQuorum
	// ConsistencyAll requires acknowledgement from all replicas.
	ConsistencyAll
)

func (cl ConsistencyLevel) toProto() pb.ConsistencyLevel {
	switch cl {
	case ConsistencyOne:
		return pb.ConsistencyLevel_CONSISTENCY_LEVEL_ONE
	case ConsistencyQuorum:
		return pb.ConsistencyLevel_CONSISTENCY_LEVEL_QUORUM
	case ConsistencyAll:
		return pb.ConsistencyLevel_CONSISTENCY_LEVEL_ALL
	default:
		return pb.ConsistencyLevel_CONSISTENCY_LEVEL_UNSPECIFIED
	}
}

// clientConfig holds the resolved configuration for a Client.
type clientConfig struct {
	consistencyLevel    ConsistencyLevel
	healthCheckInterval time.Duration
	pingTimeout         time.Duration
	maxRetries          int
	grpcDialOpts        []grpc.DialOption
}

func defaultConfig() clientConfig {
	return clientConfig{
		consistencyLevel:    ConsistencyQuorum,
		healthCheckInterval: 10 * time.Second,
		pingTimeout:         2 * time.Second,
		maxRetries:          3,
	}
}

// Option configures the Client.
type Option func(*clientConfig)

// WithHealthCheckInterval sets the background health check interval.
// Default is 10 seconds. Set to 0 to disable health checking.
func WithHealthCheckInterval(d time.Duration) Option {
	return func(c *clientConfig) { c.healthCheckInterval = d }
}

// WithPingTimeout sets the maximum duration to wait for a node readiness ping.
// Defaults to 2 seconds.
func WithPingTimeout(d time.Duration) Option {
	return func(c *clientConfig) { c.pingTimeout = d }
}

// WithGRPCDialOptions appends additional gRPC dial options.
func WithGRPCDialOptions(opts ...grpc.DialOption) Option {
	return func(c *clientConfig) { c.grpcDialOpts = append(c.grpcDialOpts, opts...) }
}

// WithMaxRetries sets the maximum number of retry attempts per operation.
// Default is 3. Set to len(addrs) to try every node before failing.
func WithMaxRetries(n int) Option {
	return func(c *clientConfig) { c.maxRetries = n }
}

// ---- Bucket Options ----

// BucketOptions configurable when creating a bucket
type BucketOptions struct {
	ReplicationFactor uint32
	MaxFileSize       uint64
}

// BucketOption modifies BucketOptions
type BucketOption func(*BucketOptions)

// WithMaxFileSize limits the max size of files in a bucket (0 = unlimited).
func WithMaxFileSize(size uint64) BucketOption {
	return func(o *BucketOptions) { o.MaxFileSize = size }
}

// ---- Upload Options ----

type uploadConfig struct {
	consistencyLevel ConsistencyLevel
}

// UploadOption configures a single upload operation.
type UploadOption func(*uploadConfig)

// WithUploadConsistency overrides the consistency level for this upload.
func WithUploadConsistency(cl ConsistencyLevel) UploadOption {
	return func(c *uploadConfig) { c.consistencyLevel = cl }
}
