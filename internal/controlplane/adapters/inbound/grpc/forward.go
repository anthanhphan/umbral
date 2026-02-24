package grpc

import (
	"context"

	"google.golang.org/grpc"

	"github.com/anthanhphan/umbral/internal/controlplane/core/ports"
)

// forwardToLeader forwards an RPC to the Raft leader if the local node is not
// the leader. Returns (response, true, nil) if forwarded successfully, or
// (nil, false, nil) if the local node IS the leader (caller should proceed).
//
// This eliminates the repeated leader-check + dial + forward pattern that was
// duplicated across every mutating CP handler method.
func forwardToLeader[Req any, Resp any](
	ctx context.Context,
	consensus ports.ConsensusProvider,
	pool *LeaderConnPool,
	call func(conn *grpc.ClientConn, ctx context.Context, req Req) (Resp, error),
	req Req,
) (resp Resp, forwarded bool, err error) {
	if consensus.IsLeader() {
		var zero Resp
		return zero, false, nil
	}

	conn, err := pool.Get(ctx, consensus)
	if err != nil {
		var zero Resp
		return zero, true, err
	}

	resp, err = call(conn, ctx, req)
	return resp, true, err
}
