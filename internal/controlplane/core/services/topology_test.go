package services

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTopologyService_JoinNode(t *testing.T) {
	cp := &mockConsensusProvider{
		applyFunc: func(data []byte, timeout time.Duration) (interface{}, error) {
			return uint64(42), nil
		},
	}
	sr := &mockStateReader{}
	svc := NewTopologyService(cp, sr)

	ver, err := svc.JoinNode(context.Background(), "node-1", "127.0.0.1:9000", 256)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ver != 42 {
		t.Errorf("expected version 42, got %d", ver)
	}

	_, err = svc.JoinNode(context.Background(), "", "127.0.0.1:9000", 256)
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("expected InvalidArgument for empty nodeID, got %v", err)
	}

	_, err = svc.JoinNode(context.Background(), "node-1", "", 256)
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("expected InvalidArgument for empty address, got %v", err)
	}
}
