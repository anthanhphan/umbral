package services

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSchemaService_CreateBucket(t *testing.T) {
	cp := &mockConsensusProvider{
		applyFunc: func(data []byte, timeout time.Duration) (interface{}, error) {
			return uint64(10), nil
		},
	}
	sr := &mockStateReader{
		countActiveNodes: func() int { return 3 },
	}
	svc := NewSchemaService(cp, sr, sr) // sr serves as both schema and topology reader in tests

	ver, err := svc.CreateBucket(context.Background(), "test_bucket", 0, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ver != 10 {
		t.Errorf("expected schema version 10, got %d", ver)
	}

	_, err = svc.CreateBucket(context.Background(), "too_many_replicas", 5, 0)
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("expected FailedPrecondition, got %v", err)
	}
}
