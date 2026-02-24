package repair

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
)

func (rc *RepairCoordinator) getConn(nodeID string) (*grpc.ClientConn, error) {
	if rc.connProvider != nil {
		return rc.connProvider.GetConn(nodeID)
	}
	return nil, fmt.Errorf("no connection provider configured for repair coordinator")
}

func (rc *RepairCoordinator) getMerkleRoot(nodeID, bucket string, rng *pb.RangePlan) ([]byte, error) {
	conn, err := rc.getConn(nodeID)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client := pb.NewMerkleServiceClient(conn)
	resp, err := client.GetMerkleRoot(ctx, &pb.MerkleRootRequest{
		Bucket:              bucket,
		RangeId:             rng.RangeId,
		Depth:               constants.MerkleTreeDepth,
		StartTokenExclusive: rng.StartTokenExclusive,
	})
	if err != nil {
		return nil, err
	}
	return resp.RootHash, nil
}

// getMerkleSubtree fetches child hashes at a given level from a remote peer.
func (rc *RepairCoordinator) getMerkleSubtree(nodeID, bucket string, rng *pb.RangePlan, level uint32) ([][]byte, error) {
	conn, err := rc.getConn(nodeID)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client := pb.NewMerkleServiceClient(conn)
	resp, err := client.GetMerkleSubtree(ctx, &pb.MerkleSubtreeRequest{
		Bucket:                 bucket,
		RangeId:                rng.RangeId,
		Level:                  level,
		SubrangeStartExclusive: rng.StartTokenExclusive,
		SubrangeEndInclusive:   rng.EndTokenInclusive,
	})
	if err != nil {
		return nil, err
	}
	return resp.ChildHashes, nil
}

// getLeafDigestsForBucket fetches leaf digests only for a specific bucket's token sub-range.
func (rc *RepairCoordinator) getLeafDigestsForBucket(nodeID, bucket string, rng *pb.RangePlan, bucketStartExcl, bucketEndIncl uint64) ([]*pb.LeafDigestEntry, error) {
	conn, err := rc.getConn(nodeID)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client := pb.NewMerkleServiceClient(conn)
	resp, err := client.GetLeafDigests(ctx, &pb.LeafDigestRequest{
		Bucket:             bucket,
		RangeId:            rng.RangeId,
		LeafStartExclusive: bucketStartExcl,
		LeafEndInclusive:   bucketEndIncl,
	})
	if err != nil {
		return nil, err
	}
	return resp.Entries, nil
}
