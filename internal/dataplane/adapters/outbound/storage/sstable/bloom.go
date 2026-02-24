// Package sstable implements sorted string tables for the LSM tree.
// This file provides a Bloom filter for probabilistic key existence checks.
package sstable

import (
	"encoding/binary"
	"math"

	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/cespare/xxhash/v2"
)

// BloomFilter is a space-efficient probabilistic data structure for set membership.
// It uses a Block-based (cache-line aware) design to minimize CPU cache misses.
type BloomFilter struct {
	bits      []byte
	numBlocks uint64
	numHash   int
}

// NewBloomFilter creates a bloom filter sized for n expected keys with
// the given false positive rate (e.g., 0.01 for 1%).
func NewBloomFilter(expectedKeys int, fpRate float64) *BloomFilter {
	if expectedKeys <= 0 {
		expectedKeys = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}

	// Optimal number of bits: m = -n*ln(p) / (ln2)^2
	m := uint64(math.Ceil(-float64(expectedKeys) * math.Log(fpRate) / (math.Ln2 * math.Ln2)))

	// Round up to 64-byte (512-bit) block boundary for cache-line optimization
	numBlocks := (m + constants.BloomBlockBits - 1) / constants.BloomBlockBits
	if numBlocks == 0 {
		numBlocks = 1
	}

	// Optimal number of hash functions: k = (m/n) * ln2
	mActual := numBlocks * constants.BloomBlockBits
	k := int(math.Ceil(float64(mActual) / float64(expectedKeys) * math.Ln2))
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}

	return &BloomFilter{
		bits:      make([]byte, numBlocks*constants.BloomBlockBytes),
		numBlocks: numBlocks,
		numHash:   k,
	}
}

// Add inserts a key into the bloom filter.
func (bf *BloomFilter) Add(key []byte) {
	h1, h2 := bf.hashes(key)

	// Select block using top 32 bits of the first hash
	blockIdx := (h1 >> 32) % bf.numBlocks
	blockStart := blockIdx * constants.BloomBlockBytes

	for i := 0; i < bf.numHash; i++ {
		// Calculate position within the 512-bit block
		pos := uint32(h1+uint64(i)*h2) % constants.BloomBlockBits
		bf.bits[blockStart+uint64(pos/8)] |= 1 << (pos % 8)
	}
}

// MayContain checks if a key might be in the set.
// Returns false only if the key is definitely NOT in the set.
func (bf *BloomFilter) MayContain(key []byte) bool {
	h1, h2 := bf.hashes(key)

	// Select block using top 32 bits of the first hash
	blockIdx := (h1 >> 32) % bf.numBlocks
	blockStart := blockIdx * constants.BloomBlockBytes

	for i := 0; i < bf.numHash; i++ {
		// Calculate position within the 512-bit block
		pos := uint32(h1+uint64(i)*h2) % constants.BloomBlockBits
		if bf.bits[blockStart+uint64(pos/8)]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

func (bf *BloomFilter) hashes(key []byte) (uint64, uint64) {
	h := xxhash.Sum64(key)
	// Split into two independent hashes using Kirsch-Mitzenmacher technique
	h1 := h
	h2 := (h >> 32) | (h << 32)
	if h2 == 0 {
		h2 = 1
	}
	return h1, h2
}

// MarshalBinary serializes the bloom filter.
func (bf *BloomFilter) MarshalBinary() []byte {
	// Format: [8: numBlocks][4: numHash][bits...]
	buf := make([]byte, 12+len(bf.bits))
	binary.BigEndian.PutUint64(buf[0:8], bf.numBlocks)
	binary.BigEndian.PutUint32(buf[8:12], uint32(bf.numHash))
	copy(buf[12:], bf.bits)
	return buf
}

// UnmarshalBloomFilter deserializes a bloom filter.
func UnmarshalBloomFilter(data []byte) *BloomFilter {
	if len(data) < 12 {
		return NewBloomFilter(1, 0.01)
	}
	numBlocks := binary.BigEndian.Uint64(data[0:8])
	numHash := int(binary.BigEndian.Uint32(data[8:12]))
	bits := make([]byte, len(data)-12)
	copy(bits, data[12:])
	return &BloomFilter{
		bits:      bits,
		numBlocks: numBlocks,
		numHash:   numHash,
	}
}
