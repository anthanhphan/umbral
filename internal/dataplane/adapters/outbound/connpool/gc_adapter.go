// Package connpool provides outbound adapters for the dataplane.
// gc_adapter.go adapts the Coordinator for ManifestGC tombstone propagation.
package connpool

import (
	"context"
	"fmt"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/core/domain"
	dpcoord "github.com/anthanhphan/umbral/internal/dataplane/core/services/coordinator"
	dprouting "github.com/anthanhphan/umbral/internal/dataplane/core/services/routing"
)

// ManifestGCAdapter implements services.QuorumWriter, allowing GC tombstones
// to be propagated to peer replicas via the Coordinator.
type ManifestGCAdapter struct {
	coord  *dpcoord.Coordinator
	router *dprouting.Router
	nodeID string
}

// NewManifestGCAdapter creates a new adapter for ManifestGC.
func NewManifestGCAdapter(coord *dpcoord.Coordinator, router *dprouting.Router, nodeID string) *ManifestGCAdapter {
	return &ManifestGCAdapter{
		coord:  coord,
		router: router,
		nodeID: nodeID,
	}
}

// WriteTombstone writes a tombstone to peer replicas via quorum write.
func (a *ManifestGCAdapter) WriteTombstone(key string, ver *pb.Version) error {
	bucket, err := extractBucket(key)
	if err != nil {
		return err
	}

	record := &pb.ObjectRecord{
		Key: &pb.KeyRef{
			Bucket:    bucket,
			ObjectKey: key,
		},
		Version:     ver,
		IsTombstone: true,
	}

	resolve := func() (*domain.RoutingInfo, error) {
		return a.router.ResolveKey(bucket, key, 3)
	}

	_, writeErr := a.coord.WriteToPeersWithRetry(
		context.Background(), record, resolve, domain.CLSpec{Required: 1},
	)
	return writeErr
}

func extractBucket(key string) (string, error) {
	if len(key) < 3 {
		return "", fmt.Errorf("key too short: %s", key)
	}
	rest := key[2:]
	for i, ch := range rest {
		if ch == '/' {
			return rest[:i], nil
		}
	}
	return "", fmt.Errorf("no bucket separator in key: %s", key)
}
