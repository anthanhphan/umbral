// Package constants centralizes tunable operational and storage-engine
// constants used across the Control Plane and Data Plane.
// Keeping them in one place makes system-wide tuning straightforward.
package constants

import "time"

// ──────────────────────────────────────
// Control Plane
// ──────────────────────────────────────

// ApplyTimeout is the maximum duration for a Raft Apply to complete.
const ApplyTimeout = 10 * time.Second

// SchemaAgreementTimeout is the maximum wait for schema consensus on DP nodes.
const SchemaAgreementTimeout = 2 * time.Second

// SchemaAgreementInterval is the polling interval during schema agreement.
const SchemaAgreementInterval = 100 * time.Millisecond

// RefreshMinInterval is the minimum interval between metadata cache refreshes.
const RefreshMinInterval = 500 * time.Millisecond

// ──────────────────────────────────────
// Data Plane — Upload / Download
// ──────────────────────────────────────

// DefaultChunkSize is the fallback chunk size when not set via YAML config.
const DefaultChunkSize = 4 * 1024 * 1024 // 4 MiB

// HintTTL is how long a hinted-handoff record is kept before expiry.
const HintTTL = 3 * time.Hour

// MaxParallelChunks is the number of concurrent chunk-write workers per upload.
const MaxParallelChunks = 4

// MaxParallelReads is the number of concurrent chunk-read workers per download.
const MaxParallelReads = 4

// MaxReadRetries is how many times a manifest fetch is retried on failure.
const MaxReadRetries = 3

// StreamBatchSize is the number of records sent per gRPC StreamRange batch.
const StreamBatchSize = 100

// ──────────────────────────────────────
// Data Plane — Coordinator
// ──────────────────────────────────────

// DefaultSpeculativeDelay is the speculative write delay before slow-path fallback.
const DefaultSpeculativeDelay = 50 * time.Millisecond

// DefaultReplicaTimeout is the maximum wait for a single replica write.
const DefaultReplicaTimeout = 5 * time.Second

// MaxWriteRetries is how many times a coordinator write is retried.
const MaxWriteRetries = 3

// ReadRepairProbability is the percentage chance (0–100) of triggering read repair.
const ReadRepairProbability = 10

// ──────────────────────────────────────
// Data Plane — GC
// ──────────────────────────────────────

// DefaultGCInterval is how often the garbage collector runs.
const DefaultGCInterval = 1 * time.Hour

// DefaultGCMaxAge is how old a pending manifest must be before GC reclaims it.
const DefaultGCMaxAge = 24 * time.Hour

// ──────────────────────────────────────
// Data Plane — Health
// ──────────────────────────────────────

// HealthAlpha is the EWMA smoothing factor for health scoring.
const HealthAlpha = 0.3

// DeadThreshold is the duration of silence before a node is considered dead.
const DeadThreshold = 30 * time.Second

// ──────────────────────────────────────
// Data Plane — Repair & Merkle
// ──────────────────────────────────────

// MerkleCacheTTL is how long a cached Merkle tree stays valid.
const MerkleCacheTTL = 5 * time.Minute

// MerkleNumBuckets is the number of leaf buckets in the Merkle tree.
// Must be a power of 2.
const MerkleNumBuckets = 256

// MerkleTreeDepth is log2(MerkleNumBuckets).
const MerkleTreeDepth = 8

// ──────────────────────────────────────
// Data Plane — Connection Pool
// ──────────────────────────────────────

// MaxPoolSize is the maximum number of gRPC connections per peer.
const MaxPoolSize = 64

// MaxIdleTime is how long an idle connection remains in the pool.
const MaxIdleTime = 5 * time.Minute

// ──────────────────────────────────────
// Storage Engine — SSTable
// ──────────────────────────────────────

// BlockSize is the target size of a single SSTable data block.
const BlockSize = 4096 // 4 KiB

// FooterSize is the fixed byte size of the SSTable footer.
const FooterSize = 48

// MagicNumber is the SSTable v1 (JSON) format identifier.
const MagicNumber uint64 = 0x53535461626C6531 // "SSTable1"

// MagicV2 is the SSTable v2 (binary + snappy) format identifier.
const MagicV2 uint64 = 0x53535461626C6532 // "SSTable2"

// NumCacheShards is the number of shards in the SSTable block cache.
const NumCacheShards = 16

// BloomBlockBits is the number of bits per bloom filter block.
const BloomBlockBits = 512

// BloomBlockBytes is BloomBlockBits / 8.
const BloomBlockBytes = 64

// ──────────────────────────────────────
// Storage Engine — WAL
// ──────────────────────────────────────

// WALBufSize is the write buffer size for the WAL.
const WALBufSize = 32 * 1024 // 32 KiB

// ──────────────────────────────────────
// Storage Engine — Memtable (SkipList)
// ──────────────────────────────────────

// SkipListMaxLevel is the maximum height of a skip list node.
const SkipListMaxLevel = 20

// SkipListProbability is the promotion probability P(level+1).
const SkipListProbability = 0.25

// ──────────────────────────────────────
// Storage Engine — Compaction
// ──────────────────────────────────────

// CompactionMaxLevels is the total number of LSM-tree levels.
const CompactionMaxLevels = 7

// L0CompactLimit triggers compaction when L0 reaches this many files.
const L0CompactLimit = 4

// CompactionSizeRatio is the size multiplier between adjacent levels.
const CompactionSizeRatio = 10

// L1MaxBytes is the maximum total size of L1 before compaction.
const L1MaxBytes = 640 * 1024 * 1024 // 640 MB

// TieredL0SizeLimit promotes to L1 when L0 exceeds this threshold.
const TieredL0SizeLimit = 256 * 1024 * 1024 // 256 MB

// ──────────────────────────────────────
// Storage Engine — Value Log
// ──────────────────────────────────────

// MaxCachedMmaps is the maximum number of mmap'ed vlog segments cached.
const MaxCachedMmaps = 64

// ──────────────────────────────────────
// Storage Engine — Write Path
// ──────────────────────────────────────

// ValueInlineThreshold is the maximum value size (bytes) inlined in SSTable.
// Values larger than this are stored in the value log.
const ValueInlineThreshold = 1024 // 1 KiB
