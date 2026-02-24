// FileServiceServer implements the public FileService gRPC server.
// This is an inbound adapter that delegates to Coordinator domain service.
package grpc

import (
	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/common/hlc"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/hintstore"
	"github.com/anthanhphan/umbral/internal/dataplane/core/domain"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
	dpcoord "github.com/anthanhphan/umbral/internal/dataplane/core/services/coordinator"
	dprouting "github.com/anthanhphan/umbral/internal/dataplane/core/services/routing"
)

// FileServiceServer implements the public FileService gRPC server.
type FileServiceServer struct {
	pb.UnimplementedFileServiceServer
	coord     *dpcoord.Coordinator
	router    *dprouting.Router
	schema    ports.SchemaProvider
	refresher ports.SchemaRefresher // optional: for cache-miss refresh
	clock     *hlc.Clock
	nodeID    string
	hintStore *hintstore.HintStore
	chunkSize uint32 // global chunk size from server YAML config
}

// NewFileServiceServer creates a new FileServiceServer.
func NewFileServiceServer(coord *dpcoord.Coordinator, router *dprouting.Router, schema ports.SchemaProvider, clock *hlc.Clock, nodeID string, hintStore *hintstore.HintStore, chunkSize uint32) *FileServiceServer {
	if chunkSize == 0 {
		panic("chunkSize must be set via config (storage.default_chunk_size_bytes)")
	}
	svc := &FileServiceServer{
		coord:     coord,
		router:    router,
		schema:    schema,
		clock:     clock,
		nodeID:    nodeID,
		hintStore: hintStore,
		chunkSize: chunkSize,
	}
	if r, ok := schema.(ports.SchemaRefresher); ok {
		svc.refresher = r
	}
	return svc
}

// buildLateHintOpt returns a WriteOption that delivers hints for late failures.
func (s *FileServiceServer) buildLateHintOpt(record *pb.ObjectRecord, _ *pb.BucketDefinition) domain.WriteOption {
	if s.hintStore == nil {
		return func(o *domain.WriteOpts) {}
	}
	return domain.WithLateHintFn(func(nodeID string) {
		s.hintStore.Store(nodeID, record, constants.HintTTL)
	})
}

// storeHintsForFailures stores hints for nodes that already failed.
func (s *FileServiceServer) storeHintsForFailures(wr *domain.WriteResult, record *pb.ObjectRecord, _ *pb.BucketDefinition) {
	if s.hintStore == nil || wr == nil {
		return
	}
	for _, nodeID := range wr.FailedNodes {
		s.hintStore.Store(nodeID, record, constants.HintTTL)
	}
}
