package state

import (
	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

// CacheMetadataSource implements metadata.MetadataSource for non-voter nodes.
// It wraps CPStateCache which polls Raft voters for metadata via gRPC.
type CacheMetadataSource struct {
	cache *CPStateCache
}

// NewCacheMetadataSource creates a MetadataSource backed by CPStateCache.
func NewCacheMetadataSource(cache *CPStateCache) *CacheMetadataSource {
	return &CacheMetadataSource{cache: cache}
}

// --- Schema ---

func (c *CacheMetadataSource) GetBucket(name string) (*pb.BucketDefinition, bool) {
	return c.cache.GetBucket(name)
}

func (c *CacheMetadataSource) EnsureBucket(name string) (*pb.BucketDefinition, bool) {
	return c.cache.EnsureBucket(name)
}

func (c *CacheMetadataSource) GetAllBuckets() []*pb.BucketDefinition {
	return c.cache.GetAllBuckets()
}

func (c *CacheMetadataSource) GetSchemaVersion() uint64 {
	return c.cache.GetSchemaVersion()
}

// --- Topology ---

func (c *CacheMetadataSource) GetTopologySnapshot() *pb.TopologySnapshot {
	return c.cache.GetTopologySnapshot()
}

func (c *CacheMetadataSource) GetTopologyVersion() uint64 {
	return c.cache.GetTopologyVersion()
}

func (c *CacheMetadataSource) GetNode(nodeID string) (*pb.NodeDescriptor, bool) {
	return c.cache.GetNode(nodeID)
}

// GetAddress implements ports.NodeResolver.
func (c *CacheMetadataSource) GetAddress(nodeID string) (string, bool) {
	n, ok := c.cache.GetNode(nodeID)
	if !ok {
		return "", false
	}
	return n.Address, true
}

// IsAlive implements hints.LivenessChecker.
func (c *CacheMetadataSource) IsAlive(nodeID string) bool {
	_, ok := c.cache.GetNode(nodeID)
	return ok
}

func (c *CacheMetadataSource) GetRangeEpoch(rangeID string) (uint64, bool) {
	s := c.cache.CPState
	s.Mu().RLock()
	defer s.Mu().RUnlock()
	rng, ok := s.Ranges[rangeID]
	if !ok {
		return 0, false
	}
	return rng.RangeEpoch, true
}

func (c *CacheMetadataSource) IsOwner(rangeID, nodeID string) bool {
	s := c.cache.CPState
	s.Mu().RLock()
	defer s.Mu().RUnlock()
	rng, ok := s.Ranges[rangeID]
	if !ok {
		return false
	}
	for _, oid := range rng.OwnersCurrent {
		if oid == nodeID {
			return true
		}
	}
	for _, oid := range rng.OwnersNext {
		if oid == nodeID {
			return true
		}
	}
	return false
}

// --- Refresh ---

func (c *CacheMetadataSource) RefreshTopology() error {
	return c.cache.RefreshTopology()
}

func (c *CacheMetadataSource) RefreshSchema() error {
	return c.cache.RefreshSchema()
}

func (c *CacheMetadataSource) EnsureTopologyVersion(minVersion uint64) error {
	return c.cache.EnsureTopologyVersion(minVersion)
}

// Cache returns the underlying CPStateCache for components that need direct access.
func (c *CacheMetadataSource) Cache() *CPStateCache {
	return c.cache
}
