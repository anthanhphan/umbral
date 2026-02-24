package coordinator

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/dataplane/core/domain"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
)

// QuorumWriter is a minimal interface for writing tombstones to peers.
type QuorumWriter interface {
	WriteTombstone(key string, ver *pb.Version) error
}

// ManifestGC scans for and deletes orphan PENDING manifests.
type ManifestGC struct {
	engine   ports.StorageEngine
	nodeID   string
	maxAge   time.Duration
	interval time.Duration
	clock    interface{ Now() *pb.HLC }
	coord    QuorumWriter
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// ManifestGCConfig configures the garbage collector.
type ManifestGCConfig struct {
	MaxAgeTTL time.Duration
	Interval  time.Duration
}

// NewManifestGC creates a new garbage collector.
func NewManifestGC(eng ports.StorageEngine, nodeID string, clock interface{ Now() *pb.HLC }, cfg ManifestGCConfig, coord QuorumWriter) *ManifestGC {
	maxAge := cfg.MaxAgeTTL
	if maxAge <= 0 {
		maxAge = constants.DefaultGCMaxAge
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = constants.DefaultGCInterval
	}
	return &ManifestGC{
		engine:   eng,
		nodeID:   nodeID,
		maxAge:   maxAge,
		interval: interval,
		clock:    clock,
		coord:    coord,
		stopCh:   make(chan struct{}),
	}
}

func (gc *ManifestGC) Start() {
	gc.wg.Add(1)
	go gc.loop()
	logger.Infow("manifest-gc: started", "interval", gc.interval, "max_age", gc.maxAge)
}

func (gc *ManifestGC) Stop() {
	close(gc.stopCh)
	gc.wg.Wait()
}

func (gc *ManifestGC) loop() {
	defer gc.wg.Done()

	select {
	case <-time.After(30 * time.Second):
	case <-gc.stopCh:
		return
	}

	ticker := time.NewTicker(gc.interval)
	defer ticker.Stop()

	for {
		gc.runOnce()
		select {
		case <-gc.stopCh:
			return
		case <-ticker.C:
		}
	}
}

func (gc *ManifestGC) runOnce() {
	records, err := gc.engine.ScanPrefix("m/")
	if err != nil {
		logger.Errorw("manifest-gc: scan error", "error", err)
		return
	}

	now := gc.clock.Now()
	nowMs := now.PhysicalMs
	collected := 0

	for _, rec := range records {
		if rec.Tombstone {
			continue
		}

		var manifest domain.Manifest
		if err := json.Unmarshal(rec.Value, &manifest); err != nil {
			continue
		}

		if manifest.State != domain.ManifestPending && manifest.State != domain.ManifestFailed {
			continue
		}

		if manifest.State == domain.ManifestPending {
			if rec.Version == nil || rec.Version.Hlc == nil {
				continue
			}
			ageMs := nowMs - rec.Version.Hlc.PhysicalMs
			if time.Duration(ageMs)*time.Millisecond < gc.maxAge {
				continue
			}
		}

		var ageStr string
		if rec.Version != nil && rec.Version.Hlc != nil {
			ageMs := nowMs - rec.Version.Hlc.PhysicalMs
			ageStr = (time.Duration(ageMs) * time.Millisecond).String()
		}
		logger.Infow("manifest-gc: deleting orphan",
			"key", rec.Key,
			"file_id", manifest.FileID,
			"state", manifest.State,
			"age", ageStr,
		)

		tombstoneVer := &pb.Version{
			Hlc:      gc.clock.Now(),
			WriterId: gc.nodeID,
		}
		if _, err := gc.engine.Put(rec.Key, nil, tombstoneVer, nil, 0, true); err != nil {
			logger.Errorw("manifest-gc: delete manifest failed", "key", rec.Key, "error", err)
			continue
		}

		gc.deleteOrphanChunks(manifest, tombstoneVer)
		collected++
	}

	if collected > 0 {
		logger.Infow("manifest-gc: cycle complete", "collected", collected)
	}
}

func (gc *ManifestGC) deleteOrphanChunks(manifest domain.Manifest, ver *pb.Version) {
	prefix := fmt.Sprintf("c/%s/%s/", manifest.Bucket, manifest.FileID)
	chunks, err := gc.engine.ScanPrefix(prefix)
	if err != nil {
		logger.Warnw("manifest-gc: chunk scan error", "prefix", prefix, "error", err)
		return
	}

	for _, chunk := range chunks {
		if chunk.Tombstone {
			continue
		}
		if _, err := gc.engine.Put(chunk.Key, nil, ver, nil, 0, true); err != nil {
			logger.Warnw("manifest-gc: delete chunk failed", "key", chunk.Key, "error", err)
		}
	}
}
