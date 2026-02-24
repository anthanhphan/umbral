package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// ---------- Mock gRPC Server ----------

type mockFileService struct {
	pb.UnimplementedFileServiceServer
	uploadData []byte
	fileID     string
	dlData     []byte
}

func (m *mockFileService) Upload(stream pb.FileService_UploadServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.GetHeader() == nil {
		return status.Error(codes.InvalidArgument, "expected header")
	}

	var buf bytes.Buffer
	for {
		msg, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			return recvErr
		}
		buf.Write(msg.GetData())
	}
	m.uploadData = buf.Bytes()
	m.fileID = "test-file-001"

	return stream.SendAndClose(&pb.UploadResponse{
		FileId:         m.fileID,
		TotalSizeBytes: uint64(buf.Len()),
		NumChunks:      1,
	})
}

func (m *mockFileService) Download(req *pb.DownloadRequest, stream pb.FileService_DownloadServer) error {
	if req.FileId == "not-found" {
		return status.Error(codes.NotFound, "file not found")
	}

	half := len(m.dlData) / 2
	if half == 0 {
		half = len(m.dlData)
	}

	if err := stream.Send(&pb.DownloadResponse{Data: m.dlData[:half]}); err != nil {
		return err
	}
	if half < len(m.dlData) {
		if err := stream.Send(&pb.DownloadResponse{Data: m.dlData[half:]}); err != nil {
			return err
		}
	}
	return nil
}

type mockSchemaService struct {
	pb.UnimplementedSchemaServiceServer
	buckets map[string]*pb.BucketDefinition
}

func (m *mockSchemaService) CreateBucket(_ context.Context, req *pb.CreateBucketRequest) (*pb.CreateBucketResponse, error) {
	if req.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}
	if _, exists := m.buckets[req.Name]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "bucket %q already exists", req.Name)
	}
	def := &pb.BucketDefinition{
		Name:              req.Name,
		ReplicationFactor: req.ReplicationFactor,
		MaxFileSize:       req.MaxFileSize,
	}
	m.buckets[req.Name] = def
	return &pb.CreateBucketResponse{SchemaVersion: 1}, nil
}

func (m *mockSchemaService) PullSchema(ctx context.Context, req *pb.PullSchemaRequest) (*pb.PullSchemaResponse, error) {
	return &pb.PullSchemaResponse{SchemaVersion: 1}, nil
}

func (m *mockSchemaService) GetBucket(_ context.Context, req *pb.GetBucketRequest) (*pb.GetBucketResponse, error) {
	b, ok := m.buckets[req.Name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "bucket %q not found", req.Name)
	}
	return &pb.GetBucketResponse{Bucket: b, SchemaVersion: 1}, nil
}

func (m *mockSchemaService) DropBucket(_ context.Context, req *pb.DropBucketRequest) (*pb.DropBucketResponse, error) {
	if _, ok := m.buckets[req.Name]; !ok {
		return nil, status.Errorf(codes.NotFound, "bucket %q not found", req.Name)
	}
	delete(m.buckets, req.Name)
	return &pb.DropBucketResponse{SchemaVersion: 2}, nil
}

func (m *mockSchemaService) AlterBucket(_ context.Context, req *pb.AlterBucketRequest) (*pb.AlterBucketResponse, error) {
	b, ok := m.buckets[req.Name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "bucket %q not found", req.Name)
	}
	b.MaxFileSize = req.MaxFileSize
	return &pb.AlterBucketResponse{SchemaVersion: 3}, nil
}

// ---------- Test Helpers ----------

type testServer struct {
	addr   string
	server *grpc.Server
	file   *mockFileService
	schema *mockSchemaService
}

func startTestServer(t *testing.T) *testServer {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	srv := grpc.NewServer()
	fileSvc := &mockFileService{dlData: []byte("hello world download data")}
	schemaSvc := &mockSchemaService{buckets: make(map[string]*pb.BucketDefinition)}

	pb.RegisterFileServiceServer(srv, fileSvc)
	pb.RegisterSchemaServiceServer(srv, schemaSvc)

	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.GracefulStop)

	return &testServer{
		addr:   lis.Addr().String(),
		server: srv,
		file:   fileSvc,
		schema: schemaSvc,
	}
}

func newTestClient(t *testing.T, addrs ...string) *Client {
	t.Helper()
	c, err := NewClient(addrs,
		WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		WithHealthCheckInterval(100*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// ---------- Connection Tests ----------

func TestNewClient_EmptyAddrs(t *testing.T) {
	_, err := NewClient(nil)
	if err == nil {
		t.Fatal("expected error for empty addrs")
	}
}

func TestNewClient_SingleNode(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	if c.TotalNodes() != 1 {
		t.Fatalf("expected 1 node, got %d", c.TotalNodes())
	}
}

func TestNewClient_MultiNode(t *testing.T) {
	ts1 := startTestServer(t)
	ts2 := startTestServer(t)
	c := newTestClient(t, ts1.addr, ts2.addr)

	if c.TotalNodes() != 2 {
		t.Fatalf("expected 2 nodes, got %d", c.TotalNodes())
	}
}

func TestNewClient_LazyConnect(t *testing.T) {
	// NewClient with unreachable addr should succeed (lazy connect)
	c, err := NewClient([]string{"127.0.0.1:1"})
	if err != nil {
		t.Fatalf("NewClient should not fail on creation: %v", err)
	}
	defer func() { _ = c.Close() }()

	// First RPC should fail
	_, err = c.GetBucket(context.Background(), "test")
	if err == nil {
		t.Fatal("expected error on RPC to unreachable server")
	}
}

// ---------- Bucket Tests ----------

func TestBucketCreateGetDrop(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	info, err := c.CreateBucket(ctx, "test-bucket", WithReplicationFactor(3))
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if info.Name != "test-bucket" || info.ReplicationFactor != 3 {
		t.Fatalf("unexpected bucket info: %+v", info)
	}

	got, err := c.GetBucket(ctx, "test-bucket")
	if err != nil {
		t.Fatalf("GetBucket: %v", err)
	}
	if got.Name != "test-bucket" {
		t.Fatalf("expected test-bucket, got %s", got.Name)
	}

	_, err = c.GetBucket(ctx, "nope")
	if err == nil {
		t.Fatal("expected error for non-existent bucket")
	}

	if err := c.DropBucket(ctx, "test-bucket"); err != nil {
		t.Fatalf("DropBucket: %v", err)
	}

	_, err = c.GetBucket(ctx, "test-bucket")
	if err == nil {
		t.Fatal("expected error after drop")
	}
}

func TestBucketCreateDuplicate(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	_, err := c.CreateBucket(ctx, "dup")
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.CreateBucket(ctx, "dup")
	if err == nil {
		t.Fatal("expected error for duplicate bucket")
	}
}

func TestAlterBucket(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	_, err := c.CreateBucket(ctx, "alter-test", WithMaxFileSize(1024))
	if err != nil {
		t.Fatal(err)
	}

	err = c.AlterBucket(ctx, "alter-test", 2048)
	if err != nil {
		t.Fatalf("AlterBucket: %v", err)
	}

	got, err := c.GetBucket(ctx, "alter-test")
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxFileSize != 2048 {
		t.Fatalf("expected max_file_size=2048, got %d", got.MaxFileSize)
	}
}

func TestAlterBucket_NotFound(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	err := c.AlterBucket(ctx, "nonexistent", 1024)
	if err == nil {
		t.Fatal("expected error for non-existent bucket")
	}
}

// ---------- Upload Tests ----------

func TestUploadDownloadRoundtrip(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	_, _ = c.CreateBucket(ctx, "test-bucket")

	payload := []byte("hello world — this is a test payload for Umbral SDK")
	result, err := c.Upload(ctx, "test-bucket", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if result.FileID != "test-file-001" {
		t.Fatalf("unexpected file ID: %s", result.FileID)
	}
	if result.TotalSizeBytes != uint64(len(payload)) {
		t.Fatalf("expected size %d, got %d", len(payload), result.TotalSizeBytes)
	}

	if !bytes.Equal(ts.file.uploadData, payload) {
		t.Fatalf("server received wrong data:\n  got:  %q\n  want: %q", ts.file.uploadData, payload)
	}
}

func TestUploadBytes(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	_, _ = c.CreateBucket(ctx, "bucket")

	payload := []byte("upload bytes test data")
	result, err := c.UploadBytes(ctx, "bucket", payload)
	if err != nil {
		t.Fatalf("UploadBytes: %v", err)
	}
	if result.FileID == "" {
		t.Fatal("expected non-empty file ID")
	}
	if !bytes.Equal(ts.file.uploadData, payload) {
		t.Fatalf("server received wrong data")
	}
}

func TestUploadWithOptions(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	_, _ = c.CreateBucket(ctx, "bucket")

	payload := []byte("small payload")
	result, err := c.Upload(ctx, "bucket", bytes.NewReader(payload),
		WithUploadConsistency(ConsistencyQuorum),
	)
	if err != nil {
		t.Fatalf("Upload with options: %v", err)
	}
	if result.FileID == "" {
		t.Fatal("expected non-empty file ID")
	}
}

// ---------- Download Tests ----------

func TestDownload(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	var buf bytes.Buffer
	if err := c.Download(ctx, "test-bucket", "any-id", &buf); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), ts.file.dlData) {
		t.Fatalf("download mismatch:\n  got:  %q\n  want: %q", buf.Bytes(), ts.file.dlData)
	}
}

func TestDownloadBytes(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	data, err := c.DownloadBytes(ctx, "test-bucket", "any-id")
	if err != nil {
		t.Fatalf("DownloadBytes: %v", err)
	}
	if !bytes.Equal(data, ts.file.dlData) {
		t.Fatalf("download mismatch:\n  got:  %q\n  want: %q", data, ts.file.dlData)
	}
}

func TestDownloadNotFound(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)
	ctx := context.Background()

	err := c.Download(ctx, "test-bucket", "not-found", io.Discard)
	if err == nil {
		t.Fatal("expected error for not-found download")
	}
}

// ---------- Failover Tests ----------

func TestFailover_UnreachableNode(t *testing.T) {
	// Node 1: unreachable, Node 2: healthy
	ts := startTestServer(t)
	c := newTestClient(t, "127.0.0.1:1", ts.addr) // port 1 is unreachable
	ctx := context.Background()

	// Operation should succeed by failing over to ts
	_, err := c.CreateBucket(ctx, "failover-test")
	if err != nil {
		t.Fatalf("expected failover to succeed: %v", err)
	}

	got, err := c.GetBucket(ctx, "failover-test")
	if err != nil {
		t.Fatalf("GetBucket after failover: %v", err)
	}
	if got.Name != "failover-test" {
		t.Fatalf("expected failover-test, got %s", got.Name)
	}
}

func TestFailover_Upload(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, "127.0.0.1:1", ts.addr)
	ctx := context.Background()

	_, _ = c.CreateBucket(ctx, "bucket")

	payload := []byte("failover upload test")
	result, err := c.Upload(ctx, "bucket", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Upload failover: %v", err)
	}
	if result.FileID == "" {
		t.Fatal("expected file ID after failover")
	}
}

func TestFailover_Download(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, "127.0.0.1:1", ts.addr)
	ctx := context.Background()

	var buf bytes.Buffer
	if err := c.Download(ctx, "bucket", "any-id", &buf); err != nil {
		t.Fatalf("Download failover: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), ts.file.dlData) {
		t.Fatalf("download data mismatch after failover")
	}
}

func TestFailover_MultiNodeRoundRobin(t *testing.T) {
	ts1 := startTestServer(t)
	ts2 := startTestServer(t)
	c := newTestClient(t, ts1.addr, ts2.addr)
	ctx := context.Background()

	// Both nodes should be able to handle operations
	_, err := c.CreateBucket(ctx, "rr-1")
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.CreateBucket(ctx, "rr-2")
	if err != nil {
		t.Fatal(err)
	}
}

// ---------- Health Check Tests ----------

func TestHealthyNodes(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.addr)

	if c.TotalNodes() != 1 {
		t.Fatalf("expected 1 total, got %d", c.TotalNodes())
	}
	if c.HealthyNodes() != 1 {
		t.Fatalf("expected 1 healthy, got %d", c.HealthyNodes())
	}
}

// ---------- Error Mapping Tests ----------

func TestErrorMapping(t *testing.T) {
	tests := []struct {
		name   string
		code   codes.Code
		msg    string
		expect error
	}{
		{"not_found", codes.NotFound, "gone", ErrNotFound},
		{"already_exists", codes.AlreadyExists, "dup", ErrAlreadyExists},
		{"exhausted", codes.ResourceExhausted, "too big", ErrSizeLimitExceeded},
		{"precondition", codes.FailedPrecondition, "pending", ErrFileNotCommitted},
		{"unavailable", codes.Unavailable, "down", ErrUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			grpcErr := status.Error(tt.code, tt.msg)
			sdkErr := mapGRPCError(grpcErr)
			if sdkErr == nil {
				t.Fatal("expected non-nil error")
			}
			if sdkErr.Error() == "" {
				t.Fatal("error message should not be empty")
			}
		})
	}
}

func TestMapGRPCError_Nil(t *testing.T) {
	if mapGRPCError(nil) != nil {
		t.Fatal("expected nil for nil error")
	}
}
