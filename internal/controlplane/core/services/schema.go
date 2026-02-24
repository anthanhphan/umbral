package services

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/controlplane/core/domain"
	"github.com/anthanhphan/umbral/internal/controlplane/core/ports"
)

type SchemaService struct {
	consensus      ports.ConsensusProvider
	schemaReader   ports.StateReader // reads from schema Raft FSM (buckets, schema version)
	topologyReader ports.StateReader // reads from topology Raft FSM (node count for validation)
}

func NewSchemaService(consensus ports.ConsensusProvider, schemaReader, topologyReader ports.StateReader) *SchemaService {
	return &SchemaService{
		consensus:      consensus,
		schemaReader:   schemaReader,
		topologyReader: topologyReader,
	}
}

func (s *SchemaService) CreateBucket(ctx context.Context, name string, replicationFactor uint32, maxFileSize uint64) (uint64, error) {
	if name == "" {
		return 0, status.Error(codes.InvalidArgument, "bucket name required")
	}

	if replicationFactor == 0 {
		replicationFactor = 3
	}
	if maxFileSize == 0 {
		maxFileSize = 64 * 1024 * 1024 // 64 MiB
	}

	ks := &pb.BucketDefinition{
		Name:              name,
		ReplicationFactor: replicationFactor,
		MaxFileSize:       maxFileSize,
	}

	if err := s.validateBucket(ks); err != nil {
		return 0, err
	}

	data, err := domain.MarshalCommand(domain.CmdCreateBucket, domain.CreateBucketData{
		Bucket: ks,
	})
	if err != nil {
		return 0, status.Errorf(codes.Internal, "marshal command: %v", err)
	}

	result, err := s.consensus.Apply(data, constants.ApplyTimeout)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "apply: %v", err)
	}

	switch v := result.(type) {
	case uint64:
		return v, nil
	case error:
		return 0, status.Errorf(codes.AlreadyExists, "%v", v)
	default:
		return 0, status.Errorf(codes.Internal, "unexpected result: %T", result)
	}
}

func (s *SchemaService) DropBucket(ctx context.Context, name string) (uint64, error) {
	if name == "" {
		return 0, status.Error(codes.InvalidArgument, "name required")
	}

	data, err := domain.MarshalCommand(domain.CmdDropBucket, domain.DropBucketData{
		Name: name,
	})
	if err != nil {
		return 0, status.Errorf(codes.Internal, "marshal: %v", err)
	}

	result, err := s.consensus.Apply(data, constants.ApplyTimeout)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "apply: %v", err)
	}

	switch v := result.(type) {
	case uint64:
		return v, nil
	case error:
		return 0, status.Errorf(codes.NotFound, "%v", v)
	default:
		return 0, status.Errorf(codes.Internal, "unexpected: %T", result)
	}
}

func (s *SchemaService) AlterBucket(ctx context.Context, name string, maxFileSize uint64) (uint64, error) {
	if name == "" {
		return 0, status.Error(codes.InvalidArgument, "bucket name required")
	}

	// Look up existing bucket to merge
	existing, ok := s.schemaReader.GetBucket(name)
	if !ok {
		return 0, status.Errorf(codes.NotFound, "bucket %q not found", name)
	}

	updated := &pb.BucketDefinition{
		Name:              existing.Name,
		ReplicationFactor: existing.ReplicationFactor,
		MaxFileSize:       maxFileSize,
	}

	data, err := domain.MarshalCommand(domain.CmdAlterBucket, domain.AlterBucketData{
		Bucket: updated,
	})
	if err != nil {
		return 0, status.Errorf(codes.Internal, "marshal: %v", err)
	}

	result, err := s.consensus.Apply(data, constants.ApplyTimeout)
	if err != nil {
		return 0, status.Errorf(codes.Internal, "apply: %v", err)
	}

	switch v := result.(type) {
	case uint64:
		return v, nil
	case error:
		return 0, status.Errorf(codes.NotFound, "%v", v)
	default:
		return 0, status.Errorf(codes.Internal, "unexpected: %T", result)
	}
}

func (s *SchemaService) GetBucket(ctx context.Context, name string) (*pb.GetBucketResponse, error) {
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}

	ks, ok := s.schemaReader.GetBucket(name)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "bucket %q not found", name)
	}

	return &pb.GetBucketResponse{
		Bucket:        ks,
		SchemaVersion: s.schemaReader.GetSchemaVersion(),
	}, nil
}

func (s *SchemaService) PullSchema(ctx context.Context, sinceVersion uint64) (*pb.PullSchemaResponse, error) {
	currentVer := s.schemaReader.GetSchemaVersion()

	if sinceVersion >= currentVer {
		return &pb.PullSchemaResponse{
			SchemaVersion: currentVer,
		}, nil
	}

	return &pb.PullSchemaResponse{
		Buckets:       s.schemaReader.GetAllBuckets(),
		SchemaVersion: currentVer,
	}, nil
}

func (s *SchemaService) validateBucket(ks *pb.BucketDefinition) error {
	active := s.topologyReader.CountActiveNodes()
	if active == 0 {
		return nil
	}
	if uint32(active) < ks.ReplicationFactor {
		return status.Errorf(codes.FailedPrecondition,
			"replication_factor %d exceeds active node count %d",
			ks.ReplicationFactor, active)
	}

	return nil
}
