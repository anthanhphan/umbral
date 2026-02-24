// SchemaProxyServer forwards schema write operations to CP and serves
// reads from the local CPStateCache.
package grpc

import (
	"context"
	"time"

	"github.com/anthanhphan/gosdk/logger"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	dpstate "github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/state"
)

// ProxyServer implements SchemaService on DP nodes by forwarding writes
// to CP and serving reads from the local cache.
type ProxyServer struct {
	pb.UnimplementedSchemaServiceServer
	cache *dpstate.CPStateCache
}

// NewProxyServer creates a new schema proxy.
func NewProxyServer(cache *dpstate.CPStateCache) *ProxyServer {
	return &ProxyServer{cache: cache}
}

// CreateBucket forwards to CP.
func (p *ProxyServer) CreateBucket(ctx context.Context, req *pb.CreateBucketRequest) (*pb.CreateBucketResponse, error) {
	conn, err := p.cache.GetConn()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "connect to CP: %v", err)
	}
	resp, err := pb.NewSchemaServiceClient(conn).CreateBucket(ctx, req)
	if err != nil {
		return nil, err
	}
	// Schema agreement wait: poll until local version converges (Cassandra pattern)
	p.awaitSchemaAgreement(resp.SchemaVersion)
	return resp, nil
}

// DropBucket forwards to CP.
func (p *ProxyServer) DropBucket(ctx context.Context, req *pb.DropBucketRequest) (*pb.DropBucketResponse, error) {
	conn, err := p.cache.GetConn()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "connect to CP: %v", err)
	}
	resp, err := pb.NewSchemaServiceClient(conn).DropBucket(ctx, req)
	if err != nil {
		return nil, err
	}
	p.awaitSchemaAgreement(resp.SchemaVersion)
	return resp, nil
}

// AlterBucket forwards to CP.
func (p *ProxyServer) AlterBucket(ctx context.Context, req *pb.AlterBucketRequest) (*pb.AlterBucketResponse, error) {
	conn, err := p.cache.GetConn()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "connect to CP: %v", err)
	}
	resp, err := pb.NewSchemaServiceClient(conn).AlterBucket(ctx, req)
	if err != nil {
		return nil, err
	}
	p.awaitSchemaAgreement(resp.SchemaVersion)
	return resp, nil
}

// awaitSchemaAgreement refreshes the local cache and polls until the local
// schema version is >= the committed version, or the timeout expires.
// This is the Cassandra "schema agreement" pattern — ensures the DP node
// sees the new schema before returning to the client.
func (p *ProxyServer) awaitSchemaAgreement(targetVersion uint64) {
	deadline := time.Now().Add(constants.SchemaAgreementTimeout)
	for time.Now().Before(deadline) {
		if err := p.cache.RefreshSchema(); err != nil {
			logger.Warnw("schema-proxy: agreement refresh failed", "error", err)
		}
		if p.cache.GetSchemaVersion() >= targetVersion {
			return
		}
		time.Sleep(constants.SchemaAgreementInterval)
	}
	logger.Warnw("schema-proxy: agreement timeout",
		"local_version", p.cache.GetSchemaVersion(),
		"target_version", targetVersion)
}

// GetBucket serves from local cache (no CP round-trip needed).
func (p *ProxyServer) GetBucket(ctx context.Context, req *pb.GetBucketRequest) (*pb.GetBucketResponse, error) {
	if req.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}

	ks, ok := p.cache.EnsureBucket(req.Name)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "bucket %q not found", req.Name)
	}
	return &pb.GetBucketResponse{Bucket: ks}, nil
}

// PullSchema serves from local cache.
func (p *ProxyServer) PullSchema(ctx context.Context, req *pb.PullSchemaRequest) (*pb.PullSchemaResponse, error) {
	currentVer := p.cache.GetSchemaVersion()
	if req.SinceSchemaVersion >= currentVer {
		return &pb.PullSchemaResponse{SchemaVersion: currentVer}, nil
	}
	return &pb.PullSchemaResponse{
		Buckets:       p.cache.GetAllBuckets(),
		SchemaVersion: currentVer,
	}, nil
}
