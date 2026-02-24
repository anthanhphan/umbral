package services

import (
	"context"
	"testing"
)

func TestMembershipService_AddVoter(t *testing.T) {
	called := false
	cp := &mockConsensusProvider{
		addVoterFunc: func(nodeID, raftAddress string) error {
			called = true
			if nodeID != "node-1" || raftAddress != "localhost:10001" {
				t.Errorf("unexpected args: %s, %s", nodeID, raftAddress)
			}
			return nil
		},
	}
	svc := NewMembershipService(cp)

	err := svc.AddVoter(context.Background(), "node-1", "localhost:10001")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Error("expected addVoterFunc to be called")
	}
}
