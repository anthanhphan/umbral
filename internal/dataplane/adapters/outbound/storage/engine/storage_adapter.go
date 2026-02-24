// Package engine provides the node-local storage engine adapter.
// storage_adapter.go wraps *Engine to satisfy ports.StorageEngine
// so core services depend on the interface, not the concrete type.
package engine

import (
	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
)

// StorageAdapter wraps *Engine to satisfy ports.StorageEngine.
type StorageAdapter struct {
	eng *Engine
}

// NewStorageAdapter creates a new adapter.
func NewStorageAdapter(eng *Engine) *StorageAdapter {
	return &StorageAdapter{eng: eng}
}

// Engine returns the underlying engine (for callers that need it directly).
func (a *StorageAdapter) Engine() *Engine {
	return a.eng
}

// Put delegates to the underlying engine.
func (a *StorageAdapter) Put(key string, value []byte, version *pb.Version, valueHash []byte, valueCRC uint32, tombstone bool) (bool, error) {
	return a.eng.Put(key, value, version, valueHash, valueCRC, tombstone)
}

// Get delegates to the underlying engine and converts the Record type.
func (a *StorageAdapter) Get(key string) (*ports.StorageRecord, bool, error) {
	rec, found, err := a.eng.Get(key)
	if err != nil || !found {
		return nil, found, err
	}
	return &ports.StorageRecord{
		Key:       rec.Key,
		Value:     rec.Value,
		Version:   rec.Version,
		ValueHash: rec.ValueHash,
		ValueCRC:  rec.ValueCRC,
		Tombstone: rec.Tombstone,
	}, true, nil
}

// Exists delegates to the underlying engine and converts the Record type.
func (a *StorageAdapter) Exists(key string) (*ports.StorageRecord, bool, error) {
	rec, found, err := a.eng.Exists(key)
	if err != nil || !found {
		return nil, found, err
	}
	return &ports.StorageRecord{
		Key:       rec.Key,
		Version:   rec.Version,
		ValueHash: rec.ValueHash,
		ValueCRC:  rec.ValueCRC,
		Tombstone: rec.Tombstone,
	}, true, nil
}

// ScanPrefix delegates to the underlying engine and converts Record types.
func (a *StorageAdapter) ScanPrefix(prefix string) ([]ports.StorageRecord, error) {
	recs, err := a.eng.ScanPrefix(prefix)
	if err != nil {
		return nil, err
	}
	result := make([]ports.StorageRecord, len(recs))
	for i, rec := range recs {
		result[i] = ports.StorageRecord{
			Key:       rec.Key,
			Value:     rec.Value,
			Version:   rec.Version,
			ValueHash: rec.ValueHash,
			ValueCRC:  rec.ValueCRC,
			Tombstone: rec.Tombstone,
		}
	}
	return result, nil
}
