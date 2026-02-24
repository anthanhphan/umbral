// Package murmur3 provides a pure-Go implementation of MurmurHash3.
// This implements the 128-bit x64 variant used by Cassandra's Murmur3Partitioner.
//
// Reference: https://github.com/aappleby/smhasher/blob/master/src/MurmurHash3.cpp
package murmur3

import (
	"math/bits"
	"unsafe"
)

const (
	c1_128 = 0x87c37b91114253d5
	c2_128 = 0x4cf5ad432745937f
)

// Sum128 computes the MurmurHash3 128-bit hash of data with seed 0.
// Returns (h1, h2).
func Sum128(data []byte) (uint64, uint64) {
	return Sum128WithSeed(data, 0)
}

// Sum128WithSeed computes the MurmurHash3 128-bit hash of data with the given seed.
func Sum128WithSeed(data []byte, seed uint64) (uint64, uint64) {
	h1, h2 := seed, seed
	nblocks := len(data) / 16

	// Body — process 16-byte blocks
	for i := 0; i < nblocks; i++ {
		k1 := getUint64(data[i*16:])
		k2 := getUint64(data[i*16+8:])

		k1 *= c1_128
		k1 = bits.RotateLeft64(k1, 31)
		k1 *= c2_128
		h1 ^= k1

		h1 = bits.RotateLeft64(h1, 27)
		h1 += h2
		h1 = h1*5 + 0x52dce729

		k2 *= c2_128
		k2 = bits.RotateLeft64(k2, 33)
		k2 *= c1_128
		h2 ^= k2

		h2 = bits.RotateLeft64(h2, 31)
		h2 += h1
		h2 = h2*5 + 0x38495ab5
	}

	// Tail — process remaining bytes
	tail := data[nblocks*16:]
	var k1, k2 uint64
	n := len(tail) & 15

	if n > 7 {
		k2 = mixTailHigh(tail[8:n])
		k2 *= c2_128
		k2 = bits.RotateLeft64(k2, 33)
		k2 *= c1_128
		h2 ^= k2
		n = 8
	}

	if n > 0 {
		k1 = mixTailLow(tail[:n])
		k1 *= c1_128
		k1 = bits.RotateLeft64(k1, 31)
		k1 *= c2_128
		h1 ^= k1
	}

	// Finalization — avalanche
	h1 ^= uint64(len(data))
	h2 ^= uint64(len(data))

	h1 += h2
	h2 += h1

	h1 = fmix64(h1)
	h2 = fmix64(h2)

	h1 += h2
	h2 += h1

	return h1, h2
}

// Sum64 computes only the lower 64 bits of MurmurHash3-128 with seed 0.
func Sum64(data []byte) uint64 {
	h1, _ := Sum128(data)
	return h1
}

func fmix64(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	k ^= k >> 33
	return k
}

// getUint64 reads a little-endian uint64 from b.
func getUint64(b []byte) uint64 {
	_ = b[7] // bounds check hint
	return *(*uint64)(unsafe.Pointer(&b[0]))
}

func mixTailHigh(tail []byte) uint64 {
	var k2 uint64
	switch len(tail) {
	case 7:
		k2 ^= uint64(tail[6]) << 48
		fallthrough
	case 6:
		k2 ^= uint64(tail[5]) << 40
		fallthrough
	case 5:
		k2 ^= uint64(tail[4]) << 32
		fallthrough
	case 4:
		k2 ^= uint64(tail[3]) << 24
		fallthrough
	case 3:
		k2 ^= uint64(tail[2]) << 16
		fallthrough
	case 2:
		k2 ^= uint64(tail[1]) << 8
		fallthrough
	case 1:
		k2 ^= uint64(tail[0])
	}
	return k2
}

func mixTailLow(tail []byte) uint64 {
	var k1 uint64
	switch len(tail) {
	case 8:
		k1 ^= uint64(tail[7]) << 56
		fallthrough
	case 7:
		k1 ^= uint64(tail[6]) << 48
		fallthrough
	case 6:
		k1 ^= uint64(tail[5]) << 40
		fallthrough
	case 5:
		k1 ^= uint64(tail[4]) << 32
		fallthrough
	case 4:
		k1 ^= uint64(tail[3]) << 24
		fallthrough
	case 3:
		k1 ^= uint64(tail[2]) << 16
		fallthrough
	case 2:
		k1 ^= uint64(tail[1]) << 8
		fallthrough
	case 1:
		k1 ^= uint64(tail[0])
	}
	return k1
}
