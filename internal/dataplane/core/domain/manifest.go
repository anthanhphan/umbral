// Package domain contains shared domain types for the dataplane.
package domain

// ManifestState represents the state of a file manifest.
type ManifestState string

const (
	ManifestPending   ManifestState = "PENDING"
	ManifestCommitted ManifestState = "COMMITTED"
	ManifestFailed    ManifestState = "FAILED"
)

// Manifest describes a file's metadata and chunk layout.
type Manifest struct {
	State     ManifestState     `json:"state"`
	FileID    string            `json:"file_id"`
	Bucket    string            `json:"bucket"`
	ChunkSize uint32            `json:"chunk_size"`
	Chunks    []ChunkDescriptor `json:"chunks"`
	TotalSize uint64            `json:"total_size"`
	NumChunks uint32            `json:"num_chunks"`
}

// ChunkDescriptor describes a single chunk.
type ChunkDescriptor struct {
	Index    uint32 `json:"index"`
	Key      string `json:"key"`
	Size     uint32 `json:"size"`
	Checksum uint32 `json:"checksum"`
}
