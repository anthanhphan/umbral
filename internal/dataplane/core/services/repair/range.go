package repair

import (
	"bytes"
	"context"
	"hash/crc32"
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/common/hlc"
)

func (rc *RepairCoordinator) repairAll() {
	snap := rc.topology.GetTopologySnapshot()
	if snap == nil {
		return
	}

	// Read adaptive concurrency under lock
	rc.mu.Lock()
	maxRepairs := rc.maxConcurrentRepairs
	rc.mu.Unlock()

	// Semaphore for max concurrent repairs
	sem := make(chan struct{}, maxRepairs)
	var wg sync.WaitGroup

	buckets := rc.schema.GetAllBuckets()
	for _, ks := range buckets {
		for _, rng := range snap.Ranges {
			// Only repair ranges where this node is an owner
			if !rc.isOwner(rng, rc.nodeID) {
				continue
			}
			// Skip non-stable ranges (MOVING, JOINING nodes don't have complete data)
			if rng.State != pb.RangeState_RANGE_STATE_STABLE {
				continue
			}

			// Pacing between range repairs to reduce I/O impact
			select {
			case <-rc.stopCh:
				wg.Wait()
				return
			case <-time.After(rc.repairPace):
			}

			sem <- struct{}{} // acquire
			wg.Add(1)
			go func(bucket string, r *pb.RangePlan) {
				defer wg.Done()
				defer func() { <-sem }() // release

				rc.repairRange(bucket, r)
			}(ks.Name, rng)
		}
	}
	wg.Wait()
}

func (rc *RepairCoordinator) repairRange(bucket string, rng *pb.RangePlan) (success bool) {
	owners := rng.OwnersCurrent
	if len(owners) < 2 {
		return true // Nothing to compare — not a failure
	}

	// Step 1: Get Merkle roots from all owners
	type rootResult struct {
		nodeID string
		hash   []byte
		err    error
	}

	results := make(chan rootResult, len(owners))
	for _, nid := range owners {
		go func(nodeID string) {
			hash, err := rc.getMerkleRoot(nodeID, bucket, rng)
			results <- rootResult{nodeID: nodeID, hash: hash, err: err}
		}(nid)
	}

	roots := make(map[string][]byte)
	hadErrors := false
	for i := 0; i < len(owners); i++ {
		select {
		case <-rc.stopCh:
			return false
		case r := <-results:
			if r.err != nil {
				logger.Errorw("repair: failed to get root",
					"node", r.nodeID, "bucket", bucket,
					"range", rng.RangeId, "error", r.err)
				hadErrors = true
				continue
			}
			roots[r.nodeID] = r.hash
		}
	}

	if len(roots) < 2 {
		return !hadErrors
	}

	// Step 2: Compare roots — if all match, range is consistent
	var refHash []byte
	allMatch := true
	for _, h := range roots {
		if refHash == nil {
			refHash = h
		} else if !bytes.Equal(refHash, h) {
			allMatch = false
			break
		}
	}

	if allMatch {
		return true
	}

	logger.Infow("repair: divergence detected, drilling down via subtree comparison",
		"bucket", bucket, "range", rng.RangeId)

	// Step 3: Subtree drill-down — get leaf-level hashes from all replicas
	// to identify only the divergent buckets, then repair only those.
	rc.repairWithDrillDown(bucket, rng, owners)
	return true // leaf repair itself is best-effort
}

// repairWithDrillDown compares leaf-level bucket hashes between replicas
// and only fetches/repairs data for divergent buckets.
func (rc *RepairCoordinator) repairWithDrillDown(bucket string, rng *pb.RangePlan, owners []string) {
	type subtreeResult struct {
		nodeID string
		hashes [][]byte
		err    error
	}

	// Fetch leaf-level hashes (level = constants.MerkleTreeDepth = 8 → 256 hashes) from all owners
	results := make(chan subtreeResult, len(owners))
	for _, nid := range owners {
		go func(nodeID string) {
			hashes, err := rc.getMerkleSubtree(nodeID, bucket, rng, constants.MerkleTreeDepth)
			results <- subtreeResult{nodeID: nodeID, hashes: hashes, err: err}
		}(nid)
	}

	nodeHashes := make(map[string][][]byte)
	for i := 0; i < len(owners); i++ {
		select {
		case <-rc.stopCh:
			return
		case r := <-results:
			if r.err != nil {
				logger.Errorw("repair: failed to get subtree hashes",
					"node", r.nodeID, "bucket", bucket,
					"range", rng.RangeId, "error", r.err)
				continue
			}
			nodeHashes[r.nodeID] = r.hashes
		}
	}

	if len(nodeHashes) < 2 {
		// Not enough data to compare — fall back to full leaf repair
		rc.repairLeaves(bucket, rng, owners)
		return
	}

	// Find the set of divergent bucket indices
	divergentBuckets := rc.findDivergentBuckets(nodeHashes)
	if len(divergentBuckets) == 0 {
		return // all bucket hashes matched
	}

	logger.Infow("repair: found divergent buckets",
		"bucket", bucket, "range", rng.RangeId,
		"divergent_count", len(divergentBuckets),
		"total_buckets", constants.MerkleNumBuckets)

	// Build a temporary local tree to get bucket token ranges
	localTree := &MerkleTree{
		startTokenExcl: rng.StartTokenExclusive,
		endTokenIncl:   rng.EndTokenInclusive,
	}

	// For each divergent bucket, fetch leaf digests only for that sub-range
	for _, bucketIdx := range divergentBuckets {
		select {
		case <-rc.stopCh:
			return
		default:
		}
		startExcl, endIncl := localTree.BucketRange(bucketIdx)
		rc.repairBucketLeaves(bucket, rng, owners, startExcl, endIncl)
	}
}

// findDivergentBuckets compares all replicas' bucket hashes and returns
// the indices of buckets where any replica differs.
func (rc *RepairCoordinator) findDivergentBuckets(nodeHashes map[string][][]byte) []int {
	return rc.collectAllDivergent(nodeHashes)
}

// collectAllDivergent finds all bucket indices where any pair of replicas disagree.
func (rc *RepairCoordinator) collectAllDivergent(nodeHashes map[string][][]byte) []int {
	seen := make(map[int]bool)
	allHashes := make([][][]byte, 0)
	for _, h := range nodeHashes {
		allHashes = append(allHashes, h)
	}

	if len(allHashes) < 2 {
		return nil
	}

	ref := allHashes[0]
	for i := 1; i < len(allHashes); i++ {
		for _, idx := range DivergentBuckets(ref, allHashes[i]) {
			seen[idx] = true
		}
	}

	result := make([]int, 0, len(seen))
	for idx := range seen {
		result = append(result, idx)
	}
	return result
}

// repairBucketLeaves repairs only the keys within a specific bucket's token sub-range.
func (rc *RepairCoordinator) repairBucketLeaves(bucket string, rng *pb.RangePlan, owners []string, bucketStartExcl, bucketEndIncl uint64) {
	type leafResult struct {
		nodeID  string
		entries []*pb.LeafDigestEntry
		err     error
	}

	results := make(chan leafResult, len(owners))
	for _, nid := range owners {
		go func(nodeID string) {
			entries, err := rc.getLeafDigestsForBucket(nodeID, bucket, rng, bucketStartExcl, bucketEndIncl)
			results <- leafResult{nodeID: nodeID, entries: entries, err: err}
		}(nid)
	}

	// Collect per-node digests
	nodeDigests := make(map[string]map[string]*pb.LeafDigestEntry)
	for i := 0; i < len(owners); i++ {
		select {
		case <-rc.stopCh:
			return
		case r := <-results:
			if r.err != nil {
				continue
			}
			m := make(map[string]*pb.LeafDigestEntry)
			for _, e := range r.entries {
				m[e.ObjectKey] = e
			}
			nodeDigests[r.nodeID] = m
		}
	}

	if len(nodeDigests) < 2 {
		return
	}

	rc.resolveAndStream(bucket, rng, nodeDigests)
}

// repairLeaves is the full-range fallback when subtree drill-down is not possible.
func (rc *RepairCoordinator) repairLeaves(bucket string, rng *pb.RangePlan, owners []string) {
	rc.repairBucketLeaves(bucket, rng, owners, rng.StartTokenExclusive, rng.EndTokenInclusive)
}

// resolveAndStream finds per-key winners and streams repairs to stale replicas.
func (rc *RepairCoordinator) resolveAndStream(bucket string, rng *pb.RangePlan, nodeDigests map[string]map[string]*pb.LeafDigestEntry) {
	// Collect all keys
	allKeys := make(map[string]bool)
	for _, m := range nodeDigests {
		for k := range m {
			allKeys[k] = true
		}
	}

	// For each key, find the winner (highest HLC version) and push to stale replicas
	for key := range allKeys {
		var winnerNode string
		var winnerEntry *pb.LeafDigestEntry

		for nodeID, m := range nodeDigests {
			entry, ok := m[key]
			if !ok {
				continue
			}
			if winnerEntry == nil || hlc.CompareVersions(entry.Version, winnerEntry.Version) > 0 {
				winnerNode = nodeID
				winnerEntry = entry
			}
		}

		if winnerNode == "" {
			continue
		}

		// Check which replicas are stale for this key
		for nodeID, m := range nodeDigests {
			if nodeID == winnerNode {
				continue
			}
			entry, ok := m[key]
			if !ok || !bytes.Equal(entry.ValueHash, winnerEntry.ValueHash) {
				// This node is stale — stream the object from winner to stale node
				rc.streamRepairKey(winnerNode, nodeID, bucket, key, rng)
			}
		}
	}
}

func (rc *RepairCoordinator) streamRepairKey(sourceNode, targetNode, bucket, key string, rng *pb.RangePlan) {
	// Get full object from source
	conn, err := rc.getConn(sourceNode)
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	snap := rc.topology.GetTopologySnapshot()
	fence := &pb.FenceHeader{
		TopologyVersion: snap.TopologyVersion,
		RangeEpoch:      rng.RangeEpoch,
		RangeId:         rng.RangeId,
		CoordinatorId:   rc.nodeID,
	}

	srcClient := pb.NewReplicaServiceClient(conn)
	getResp, err := srcClient.GetObject(ctx, &pb.GetObjectRequest{
		Fence: fence,
		Key:   &pb.KeyRef{Bucket: bucket, ObjectKey: key},
	})
	if err != nil || !getResp.Found {
		return
	}

	// Validate CRC before writing to target to prevent corruption spread
	rec := getResp.Record
	if len(rec.Value) > 0 && rec.ValueCrc32 != 0 {
		if crc32.ChecksumIEEE(rec.Value) != rec.ValueCrc32 {
			logger.Warnw("repair: CRC mismatch from source, skipping repair",
				"source", sourceNode, "bucket", bucket, "key", key)
			return
		}
	}

	// Put to target
	tgtConn, err := rc.getConn(targetNode)
	if err != nil {
		return
	}

	tgtClient := pb.NewReplicaServiceClient(tgtConn)
	if _, err := tgtClient.PutObject(ctx, &pb.PutObjectRequest{
		Fence:  fence,
		Record: rec,
	}); err != nil {
		logger.Errorw("repair: put to target failed",
			"target", targetNode, "bucket", bucket,
			"key", key, "error", err)
	}
}

func (rc *RepairCoordinator) isOwner(rng *pb.RangePlan, nodeID string) bool {
	for _, id := range rng.OwnersCurrent {
		if id == nodeID {
			return true
		}
	}
	for _, id := range rng.OwnersNext {
		if id == nodeID {
			return true
		}
	}
	return false
}
