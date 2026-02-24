// Package domain contains shared domain types for the dataplane.
// This package has NO infrastructure dependencies.
package domain

import (
	"encoding/binary"
	"hash/crc32"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"

	"github.com/cespare/xxhash/v2"
)

// CompositeKey creates a storage key from a KeyRef.
func CompositeKey(key *pb.KeyRef) string {
	return key.ObjectKey
}

// ComputeValueHash computes the xxhash64 of a value.
func ComputeValueHash(value []byte) []byte {
	h := xxhash.Sum64(value)
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, h)
	return buf
}

// ComputeCRC32 computes CRC32 of a value.
func ComputeCRC32(value []byte) uint32 {
	return crc32.ChecksumIEEE(value)
}
