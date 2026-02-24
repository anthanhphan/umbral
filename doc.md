# Umbral — Architecture & System Flows

## 1. Overview

Umbral is a **peer-to-peer distributed file storage system**. Files are split into fixed-size **chunks** (256 KiB), replicated across the cluster using **consistent hashing + quorum replication** with tunable consistency levels (ONE, QUORUM, ALL).

**Tech stack**: Go · gRPC (streaming) · HashiCorp Raft · HashiCorp Memberlist (SWIM) · Custom LSM-tree storage engine.

**Reference deployment**: 3 voter nodes (running Raft) + N non-voter data nodes. Docker-compose ships a 6-node cluster (3+3).

---

## 2. High-Level Architecture

```mermaid
graph TB
    SDK["Go SDK"] -->|"gRPC Stream"| AnyNode["Any Node"]
    CLI["umbral-cli"] -->|"gRPC Unary"| Voter

    subgraph Cluster
        subgraph Voter["Control Plane"]
            Raft["Raft Consensus<br/>Schema + Topology"]
        end

        subgraph Data["Data Plane (All Nodes)"]
            Service["Quorum R/W<br/>+ Hash Ring Routing"]
            Engine["LSM Storage"]
        end

        Gossip(("Gossip<br/>SWIM UDP"))
    end

    Voter -->|"topology + schema"| Data
    Data <-->|"gRPC replicate"| Data
    Voter <-->|"Raft TCP"| Voter
    Gossip -.->|"liveness<br/>versions<br/>health"| Voter
    Gossip -.->|"liveness<br/>versions<br/>health"| Data
    Service --> Engine
    Data -.->|"gRPC poll<br/>(non-voter)"| Voter
```

This diagram shows Umbral's overall architecture, which is split into two distinct planes connected by a gossip overlay.

The **Control Plane** runs only on 3 voter nodes and is responsible for all cluster metadata — bucket definitions (schema) and node/range topology. It uses **Raft consensus** to guarantee linearizable, strongly consistent metadata. We chose to run **two independent Raft groups** (one for schema, one for topology) so that a burst of topology changes (like a rolling restart) cannot block bucket creation operations. Voter nodes communicate via **Raft TCP** for log replication and leader election.

The **Data Plane** runs on **all nodes** (both voter and non-voter). It handles the actual file storage — chunking, quorum-based replication, and reads/writes to the custom LSM storage engine. Data nodes communicate with each other via **gRPC** for replication, hint delivery, and Merkle repair. The control plane feeds topology and schema snapshots down to the data plane so the Router knows which nodes own which token ranges.

The **Gossip layer** (SWIM protocol via HashiCorp Memberlist) connects all nodes via **UDP**. It serves three purposes: (1) failure detection — SWIM probes detect dead nodes within ~30 seconds, (2) version broadcasting — when metadata changes, the new version number is multicast to 3 random peers for rapid propagation, and (3) health signaling — nodes piggyback flags like `overloaded` and `diskPressure` on gossip metadata so the coordinator can route around degraded nodes.

**Client connectivity**: The Go SDK connects to **any node** (voter or non-voter) via gRPC streaming for file upload/download. The CLI connects to **voter nodes** for admin operations; if it hits a follower, the request is transparently forwarded to the Raft leader. This design means the data path scales horizontally with non-voter nodes, while the metadata path remains strongly consistent on a small voter set.

**Design strengths**: The separation of metadata (Raft, linearizable) from data (quorum, tunable) means Umbral gets the best of both worlds — it avoids Cassandra's split-brain schema problem while maintaining Dynamo-style high-throughput data writes. The gossip overlay decouples failure detection from both consensus and replication, so none of the three systems blocks on each other.

### Protocol Summary

| Path | Protocol | Purpose |
|------|----------|---------|
| Client ↔ Node | gRPC (HTTP/2) | File upload/download (streaming), admin ops (unary) |
| Voter ↔ Voter | Raft TCP | Metadata consensus — schema and topology replication |
| Node ↔ Node | gRPC | Data replication, hint delivery, Merkle repair |
| All ↔ All | SWIM UDP | Failure detection, version broadcast, health flags |
| Non-voter → Voter | gRPC Poll | Metadata sync for nodes not running Raft |

---

## 3. System Flows

### 3.1 Create Bucket

```mermaid
sequenceDiagram
    participant CLI as CLI / SDK
    participant V as Voter Node
    participant Raft as Schema Raft
    participant All as All Nodes

    CLI->>V: CreateBucket(name, RF=3)
    V->>V: Validate RF ≤ active nodes

    alt V is leader
        V->>Raft: raft.Apply(CreateBucket)
    else V is follower
        V->>V: Forward to leader
    end

    Raft->>Raft: Replicate → commit → SchemaVersion++
    Raft-->>V: OK
    V->>All: Gossip multicast new SchemaVersion
    V-->>CLI: Success
```

**Walkthrough:**

When a client wants to create a new bucket (a logical namespace for files, similar to an S3 bucket or a Cassandra keyspace), it sends a `CreateBucket` request specifying the bucket name and replication factor (RF). The request arrives at any voter node.

First, the voter **validates** that the requested RF does not exceed the number of active data nodes in the cluster. This is important because if RF=3 but only 2 nodes exist, the system could never satisfy a quorum write.

Next, the voter checks whether it is the **Raft leader** for the Schema group. If it is the leader, it directly applies the command to Raft. If it is a follower, it transparently **forwards** the request to the current leader via a `LeaderConnPool` (a gRPC connection pool that tracks the leader address). The client never needs to know which voter is the leader — this is a key usability advantage over systems that require clients to discover the leader themselves.

The Raft leader serializes the command as a protobuf `CmdCreateBucket` and calls `raft.Apply()`. This replicates the log entry to all followers. Once a **majority** (2 of 3 voters) acknowledges, the entry is committed and applied to the **FSM (Finite State Machine)**, which stores the bucket definition in memory and increments the `SchemaVersion` counter.

After Raft commit, the voter sends the new `SchemaVersion` into the **gossip mesh** via an active UDP multicast to 3 random peers. These peers further propagate the version, so within seconds all non-voter nodes learn that a new schema version exists and trigger a `RefreshSchema()` call to fetch the updated bucket definitions.

**Why Raft for bucket management?** In Cassandra, schema changes go through gossip-based agreement, which can lead to conflicting schemas when two nodes simultaneously create the same bucket with different settings. Raft gives us **linearizability** — it is physically impossible for two conflicting bucket definitions to be committed. This is a deliberate design choice to trade slightly higher latency on rare metadata operations for absolute correctness.

**Why is FSM idempotency important?** If the Raft leader crashes after appending the log entry but before responding to the client, the client will timeout and retry. The FSM's `doCreateBucket` implementation checks `if _, exists := Buckets[name]` — if the bucket already exists from the first (committed but unacknowledged) attempt, the retry is a no-op. This makes the entire flow **exactly-once** from the client's perspective.

---

### 3.2 Upload / Download File

The manifest and each chunk have **different keys**, so they are hashed **separately** and may land on **different replica sets**:

```mermaid
graph TB
    C["Client"] -->|"stream data"| Coord["Coordinator Node"]

    Coord -->|"① hash manifest key<br/>m/bucket/fileID"| Ring1["Hash Ring"]
    Ring1 --> MR["Manifest Replicas<br/>(Node A, B, C)"]
    MR -->|"QUORUM ack"| Coord

    Coord -->|"② hash chunk key<br/>c/bucket/fileID/0"| Ring2["Hash Ring"]
    Ring2 --> CR0["Chunk 0 Replicas<br/>(Node D, E, F)"]
    CR0 -->|"QUORUM ack"| Coord

    Coord -->|"③ hash chunk key<br/>c/bucket/fileID/1"| Ring3["Hash Ring"]
    Ring3 --> CR1["Chunk 1 Replicas<br/>(Node A, C, D)"]
    CR1 -->|"QUORUM ack"| Coord

    Coord -->|"④ hash manifest key<br/>(update COMMITTED)"| Ring1
```

**Walkthrough:**

This diagram illustrates the most critical data path in Umbral — how a file upload is distributed across the cluster through **two separate levels of hashing**.

When a client uploads a file, any node in the cluster can serve as the **coordinator**. The coordinator generates a UUID for the file and begins a multi-step process:

**Step ①** — The coordinator creates a **PENDING manifest** (a JSON metadata object at key `m/<bucket>/<fileID>`) that tracks the file's chunk list, total size, and current state. This manifest key is hashed through Murmur3-128 to find its position on the consistent hash ring, which determines a replica set (say Node A, B, C). The manifest is written at **QUORUM** consistency — at least 2 of 3 replicas must acknowledge.

**Steps ② ③** — As the client streams data, the coordinator buffers it into 256 KiB chunks. Each chunk gets a unique key `c/<bucket>/<fileID>/<index>`, and here is the crucial design point: **each chunk key produces a different Murmur3 hash**, so each chunk lands on a **potentially different set of replicas**. Chunk 0 might go to Node D, E, F while Chunk 1 goes to Node A, C, D. This automatic scattering is a major strength — a large file's data is naturally distributed across the cluster, preventing any single node from becoming a bottleneck. Chunks are written in parallel (4 workers), each at QUORUM consistency.

**Step ④** — After all chunks succeed, the coordinator updates the manifest from `PENDING` to `COMMITTED` at the same manifest replicas. If any chunk write fails and the manifest is never committed, the **Manifest GC** (background process) will eventually clean up the orphaned PENDING manifest and its chunks.

**For downloads**, the process reverses: the manifest is read at QUORUM with a **digest comparison** — one replica returns the full manifest, the other returns just the version+hash. If they disagree, the newer version is used and the stale replica is repaired asynchronously (**read repair**). Then each chunk is fetched from its own replica set at CL=1 (since chunks are immutable, one copy is always correct), with CRC32 verification before streaming to the client.

**Techniques and design strengths:**

- **Consistent hashing with VNodes** — Murmur3-128 hashing with 256 virtual nodes per physical node ensures uniform data distribution. The key insight is that a file's manifest and chunks hash to different ring positions, so a single file's data automatically fans out across many nodes. This eliminates the hot-node problem that would occur if all of a file's data landed on the same 3 replicas.

- **Tunable consistency levels** — The client chooses ONE, QUORUM (RF/2+1), or ALL per request. With QUORUM writes + QUORUM reads, the overlap guarantee (W+R > N) ensures read-your-writes consistency. CL=ONE is available for low-latency reads where slight staleness is acceptable.

- **Fencing headers** — Every replica RPC carries a `FenceHeader{topology_version, range_epoch, range_id}`. If a node join or decommission has changed the ring topology, replicas will reject writes with stale routing information. The coordinator detects this, refreshes its topology, and retries (up to 3 times). This prevents data from landing on the wrong nodes during topology transitions.

- **HLC timestamps** — Each write receives a Hybrid Logical Clock timestamp `(physical_ms, logical, writer_id)`. This enables Last-Writer-Wins conflict resolution without requiring tightly synchronized NTP clocks. Even if two nodes have clock skew, the logical counter ensures causal ordering.

- **Speculative reads** — If the best replica (chosen by the HealthScorer based on gossip health data) doesn't respond within 50ms, a parallel read fires to the next-best replica. This dramatically cuts tail latency (p99) without always doubling read traffic — speculative reads only trigger when a replica is slow.

- **Hinted handoff** — If one of the 3 replicas is down during a chunk write, the coordinator still succeeds at QUORUM (2/3 acks) and stores the failed write as a **hint** for the dead node. When that node recovers, the hint scheduler automatically replays the write. This means temporary node failures don't cause data loss — the system self-heals.

---

### 3.3 Node Join + Data Moving

```mermaid
sequenceDiagram
    participant New as New Node
    participant Gossip as Gossip Mesh
    participant Raft as Topology Raft
    participant Old as Current Owners

    New->>Gossip: Join gossip mesh
    New->>Raft: JoinNode(256 tokens)
    Raft->>Raft: Assign tokens → recompute ranges
    Raft->>Raft: Affected ranges → MOVING state

    loop Each MOVING range
        New->>Old: Stream data (gRPC)
        Old-->>New: Data transferred
        New->>Raft: MarkRangeReady
    end

    Raft->>Raft: FinalizeMove → STABLE
    Note over New: Node now serves normal traffic
```

**Walkthrough:**

Adding a new node to an Umbral cluster is a multi-phase process that carefully balances data safety with availability.

The new node first **joins the gossip mesh** by contacting seed nodes. At this point it is visible to other nodes for health monitoring, but it does not yet own any data or serve any traffic.

Next, the new node sends a `JoinNode` request to the Topology Raft leader, requesting 256 virtual node tokens. The Raft FSM generates these tokens deterministically via `Murmur3(nodeID, vnodeIndex)` and calls `recomputeRanges()`. This function determines which existing token ranges are now affected by the new tokens — some existing ranges need to be split, and portions of their data need to migrate to the new node. The FSM marks these affected ranges as **MOVING** and increments `TopologyVersion`.

During the **MOVING state**, the system maintains availability through a dual-ownership model: reads continue to be served by the **current owners** (who still have the complete data), while writes go to **both** current and next owners (so the new node starts accumulating new data immediately). This is critical — there is no downtime window.

The new node's **BootstrapCoordinator** (a background process) then streams data from current owners for each MOVING range. This uses the gRPC `StreamService` to efficiently transfer large volumes of key-value data. As each range is fully transferred, the new node reports `MarkRangeReady` to the Topology Raft.

Once **all** next owners report ready for a range, the Raft leader calls `FinalizeMove`, transitioning the range to **STABLE**. At this point, the new node becomes the authoritative owner and begins serving reads for that range.

**Techniques and design strengths:**

- **Virtual nodes (VNodes)** — Each node gets 256 tokens, meaning a join only disturbs ~1/N of existing ranges (where N is the total number of nodes). Without VNodes, adding one node to a 10-node cluster would move ~10% of data from just one neighbor; with VNodes, the load is spread across all nodes because the 256 tokens are scattered around the ring.

- **Range state machine (STABLE → MOVING → STABLE)** — This explicit state tracking through Raft ensures all nodes agree on range ownership at every point. There is no window where two nodes disagree about who owns a range — a problem that plagues eventually-consistent topology management.

- **Raft-managed topology** — All ownership changes are linearized through Raft consensus. This is a deliberate departure from Cassandra's gossip-based ring management, where nodes could temporarily disagree about token ownership during joins. The trade-off is slightly higher join latency, but zero ownership ambiguity.

- **Zero-downtime migration** — Because reads are served from current owners and writes go to both sets, the cluster never stops accepting requests during a node join. This is essential for production systems.

- **Gossip-accelerated topology propagation** — After Raft commits the new topology version, it is gossip-multicast to 3 random peers immediately. All nodes refresh their routing tables within seconds, minimizing the window of stale-topology errors.

---

### 3.4 Node Failure + Recovery

```mermaid
sequenceDiagram
    participant Dead as Failed Node
    participant Gossip as Gossip Mesh
    participant Writer as Writing Node
    participant Alive as Alive Replicas

    Gossip->>Gossip: SWIM probe fails → mark Dead
    Gossip->>Writer: Health update: node down

    Note over Writer: Writes continue with quorum (2/3)
    Writer->>Alive: PutObject (quorum OK)
    Writer->>Writer: Store hint for Dead node

    Dead->>Gossip: Node recovers → rejoin
    Gossip->>Writer: Health update: node alive

    loop Hint Scheduler (every N seconds)
        Writer->>Dead: DeliverHints (gRPC batch)
        Dead-->>Writer: ACK → delete hint
    end

    Note over Dead: Data restored via hints
```

**Walkthrough:**

This diagram shows Umbral's self-healing response when a node crashes, and the multi-layer recovery process when it comes back.

When a node dies, the **SWIM gossip protocol** detects it within about 30 seconds through a sequence of probes: first a direct UDP probe, then indirect probes via K random peers, then a suspicion period. Once confirmed dead, the gossip layer notifies all other nodes via the `OnHealth` callback, which updates the **HealthScorer**. The scorer immediately deprioritizes the dead node so that read coordinators stop routing traffic to it.

**During the outage**, the system continues operating normally for writes that involve the dead node. With RF=3 and the dead node being one of the 3 replicas, the coordinator sends PutObject to all 3, gets 2 acks from the alive replicas (satisfying QUORUM), and records the failed write as a **hint** for the dead node. The coordinator has a per-node **circuit breaker** — after 3 consecutive failures to the dead node, the circuit opens and subsequent writes to that node return an error immediately (no timeout wait), making hint creation nearly instantaneous.

**When the node recovers**, it rejoins the gossip mesh and the HealthScorer marks it alive again. The **Hint Scheduler** (a background loop running every N seconds) notices pending hints for the recovered node, checks liveness, and delivers them in batches via gRPC `DeliverHints`. The delivery uses a **peek/ack** protocol: hints are read from disk without deletion (`peek`), sent to the target, and only deleted after the target acknowledges successful storage (`ack`). This prevents data loss if the delivery connection drops midway.

**Techniques and design strengths:**

- **SWIM failure detection** — The SWIM protocol (Scalable Weakly-consistent Infection-style Membership) is faster and more accurate than simple heartbeat-based detection. Direct + indirect probes give high confidence with low bandwidth. Unlike Cassandra's phi-accrual detector, SWIM provides binary alive/dead decisions with configurable suspicion timeouts.

- **Hinted handoff with peek/ack** — The peek/ack pattern is a critical safety mechanism. In a naive implementation, deleting a hint before confirmed delivery could lose data. By peeking first and only acking after successful delivery, we guarantee at-least-once delivery. Hints are stored as per-target newline-delimited JSON segment files, lazy-loaded from disk at startup.

- **Hint TTL and eviction** — Hints expire after 3 hours (configurable) and are capped at 10,000 per target node (oldest evicted FIFO). This bounds hint storage consumption. If a node is down longer than TTL, the **anti-entropy repair** process catches the gap — this is why the multi-layer recovery model is so important.

- **Circuit breaker pattern** — The per-node circuit breaker (3 failures → 30s open → half-open → closed) prevents cascading failures. Without it, the coordinator would waste 5 seconds per write waiting for TCP timeout to the dead node. With it, the coordinator fails fast, stores a hint, and moves on. This keeps write latency low even during node failures.

- **Health scoring** — Gossip piggybacks health flags (`overloaded`, `diskPressure`) on node metadata. The scorer uses these to rank replicas, routing reads away from degraded nodes even before they are fully dead. This provides proactive degradation rather than reactive failure handling.

---

### 3.5 Anti-Entropy Repair

```mermaid
sequenceDiagram
    participant A as Node A (owner)
    participant B as Node B (peer replica)

    Note over A: Periodic trigger (every ~1h)

    loop Each range owned by this node
        A->>A: Build Merkle tree (256 buckets, SHA-256)
        A->>B: ExchangeTree (gRPC)
        B->>B: Build local Merkle tree
        B-->>A: Return tree

        A->>A: Compare trees → find divergent buckets

        alt Divergence found
            A->>B: StreamRepair (sync data)
            Note over A,B: Data consistent again
        end
    end
```

**Walkthrough:**

Anti-entropy repair is Umbral's **last line of defense** for data consistency. While hinted handoff and read repair handle most inconsistencies, anti-entropy is the only mechanism that can catch **every** divergence — including data that was never read (so read repair never triggered) and hints that expired or were evicted before delivery.

Every ~1 hour (configurable), the **RepairCoordinator** on each node iterates over all token ranges the node owns. For each range, it builds a **Merkle tree** — a 256-bucket SHA-256 hash tree with 511 nodes total (~16 KiB in memory). Keys within the range are partitioned into 256 hash buckets, and each bucket's hash is computed from its contained key-value pairs. These bucket hashes are then combined up the tree to produce a single root hash.

The node then sends its Merkle tree to each **peer replica** for the same range via `ExchangeTree` (gRPC). The peer builds its own tree and returns it. The initiator **compares** the two trees: if the root hashes match, the replicas are identical and no further work is needed. If they differ, the comparison drills down the tree to find exactly which of the 256 buckets diverge — this is the fundamental efficiency of Merkle trees: O(1) to verify consistency, O(log N) to find divergences.

For divergent buckets, the initiator streams the actual key-value data via `StreamRepair` to synchronize the replicas. The repair uses Umbral's standard conflict resolution — **HLC timestamps with LWW** — so the newer version wins regardless of which direction the repair goes.

**Techniques and design strengths:**

- **Merkle tree comparison** — This is the same algorithm used by Cassandra, Dynamo, and Bitcoin. The tree structure allows O(1) equality checks (compare root hashes) and O(log N) divergence localization (drill into differing subtrees). For a range with millions of keys, only the ~256 bucket boundaries matter, not individual keys. This makes repair bandwidth-efficient even for large datasets.

- **Incremental dirty tracking** — When a write modifies a key, the Merkle tree marks only the affected bucket and its ancestors as dirty. On the next repair cycle, only dirty buckets are recomputed, not the entire tree. This makes tree construction much cheaper for busy ranges.

- **Pacing and concurrency limits** — Repair introduces 500ms of delay between ranges and caps concurrent repairs at 2. This prevents the repair process from consuming all network bandwidth and disk I/O, which would degrade normal read/write traffic. The 30-second initial delay after startup gives the cluster time to stabilize before repair kicks in.

- **CRC corruption guard** — Before repairing a stale replica, Node A verifies the CRC32 integrity of its own data. If the CRC check fails (indicating bit-rot or disk corruption), the repair is **skipped** and a warning is logged. This prevents a corrupted node from spreading bad data to healthy replicas — an often-overlooked failure mode in repair systems.

- **Defense in depth (three-layer recovery)** — Umbral's three recovery mechanisms operate at different timescales and cover each other's blind spots:
  - **Hinted handoff** (seconds): Catches writes that failed during the operation. Fast but bounded by TTL and capacity.
  - **Read repair** (on read): Catches stale data on read access. Only works if someone actually reads the key. 10% probabilistic for CL=1 reads.
  - **Anti-entropy repair** (hourly): Catches everything else — expired hints, never-read keys, bit-rot, any inconsistency. The ultimate safety net.
  
  This layered approach means the system converges to consistency even under worst-case scenarios: hints expire, no one reads stale keys, but anti-entropy still finds and fixes every divergence.

---

## 4. Control Plane vs Data Plane

| Aspect | Control Plane | Data Plane |
|--------|--------------|------------|
| Scope | Bucket schemas, node topology, range plans | File chunks, manifests, replicas |
| Consensus | Multi-Raft (2 independent groups) | Quorum replication (tunable CL) |
| Storage | BoltDB (Raft log + stable store) | LSM tree (WAL + SkipList + SSTable + VLog) |
| Nodes | Voter only (3 nodes) | All nodes |
| Mutation rate | Rare (bucket create, node join) | High (every file write) |
| Consistency | Linearizable | Tunable (ONE / QUORUM / ALL) |

> **Why two separate Raft groups?** Schema mutations (create/drop bucket) and Topology mutations (join/decommission node) have different rates and conflict domains. Separating them prevents a burst of topology changes (e.g., rolling restart) from blocking bucket operations.

---

## 5. Background Flows

All background goroutines are initialized in `bootstrap/server.go`:

### ① Hint Delivery Scheduler
Periodically scans pending hints, checks target liveness via gossip, and delivers in batches via gRPC `DeliverHints`. Uses peek/ack pattern — hints are only deleted after confirmed delivery. Max 3 concurrent target deliveries. Also purges expired hints (TTL default 3h).

### ② Anti-Entropy Repair Coordinator
Runs every ~1 hour (configurable). For each range the node owns, builds a Merkle tree and compares with peer replicas. Syncs divergent data. Paced at 500ms between ranges with max 2 concurrent repairs. 30s initial delay for cluster stabilization.

### ③ Manifest Garbage Collector
Scans for orphan PENDING/FAILED manifests past their TTL. Writes tombstones locally and propagates via quorum write. Also deletes orphan chunks associated with garbage-collected manifests. 30s initial delay.

### ④ Topology Refresh Loop
Every 5 seconds: pulls latest topology snapshot → updates the Router hash ring → updates gossip metadata versions → cleans up stale connections → evicts connections for decommissioned nodes.

### ⑤ LSM Compaction Manager
Every 1 second: checks if L0 has > 4 SSTables → triggers compaction. Supports leveled (default) or tiered strategy. 7 levels with 10x size ratio per level, L1 max 640 MiB.

### ⑥ Gossip Agent (SWIM)
Continuously running via HashiCorp Memberlist. Performs UDP probes for failure detection, version multicast (fanout=3) for rapid metadata propagation, and piggybacks health flags (overloaded, diskPressure). Metadata payload: 26 bytes binary.

### ⑦ Bootstrap Coordinator
Active when a node joins and has MOVING ranges. Streams data from current owners via gRPC, then reports `MarkRangeReady` for each completed range.

### ⑧ CPStateCache Polling (non-voter only)
Polls voter nodes via gRPC at configurable intervals to fetch latest schema + topology. Caches locally and serves to Router and FileService.

---

## 6. Data Flow

### Key → Token → Replicas

```
Key: "bucket:objectKey"
  → Murmur3_128(key) → upper 64 bits = Token
  → Walk clockwise on hash ring
  → Select RF distinct nodes = Replica set
```

### Write Path (per replica)

```
PutObject(record)
  → Validate FenceHeader (topology_version, range_epoch)
  → HLC timestamp comparison (reject if stale version)
  → WAL append (fsync)
  → SkipList memtable insert
  → Return applied=true/false
```

### Read Path (per replica)

```
GetObject(key)
  → Check active memtable
  → Check immutable memtable
  → Check L0 SSTables (Bloom filter → skip if negative)
  → Check L1…L6 SSTables
  → If value > 1KiB → VLog seek by pointer
  → Block cache (256MiB, 16-shard LRU) accelerates SSTable reads
```

### Value Separation

```
Value ≤ 1KiB → stored inline in SSTable
Value > 1KiB → appended to VLog (append-only), SSTable stores pointer only
  → Reduces write amplification during compaction
```

---

## 7. Fault Tolerance

### Multi-layer Data Recovery

```mermaid
graph LR
    Write["Write fails<br/>at 1 replica"] --> Hint["① Hinted Handoff<br/>(seconds)"]
    Hint --> ReadRepair["② Read Repair<br/>(on next read)"]
    ReadRepair --> AntiEntropy["③ Anti-Entropy<br/>(periodic, hours)"]
    
    style Hint fill:#4caf50,color:#fff
    style ReadRepair fill:#2196f3,color:#fff
    style AntiEntropy fill:#ff9800,color:#fff
```

| Layer | Timing | Scope |
|-------|--------|-------|
| Quorum Write | Real-time | Every write, RF replicas |
| Hinted Handoff | Seconds | Failed replicas, auto-replay on recovery |
| Read Repair | On read | Async fix stale replicas (10% probabilistic for CL=1) |
| Anti-Entropy | Hours | Full Merkle tree scan, catches everything missed |

### Fencing

Every replica RPC carries `FenceHeader{topology_version, range_epoch, range_id, coordinator_id}`:
- Rejects if `topology_version < current - 1`
- Rejects if `range_epoch` does not match
- Coordinator auto-retries with `RefreshTopology` (max 3 attempts)

### Circuit Breaker

```
Closed → (3 failures) → Open → (30s cooldown) → Half-Open → (1 success) → Closed
```

Per-node in ConnPool. When Open → writes return error immediately → hints stored → prevents cascading failure.

### Backpressure

| Level | Mechanism |
|-------|-----------|
| Storage | Memtable full + flush in progress → reject write |
| gRPC | `MaxConcurrentUploads` semaphore on stream interceptor |
| HTTP/2 | Flow control 8MiB/stream, 16MiB/connection |
| Hints | Cap 10,000/target, oldest evicted FIFO |

### CRC Corruption Guard

- **Write**: CRC32 per chunk
- **Download**: verify CRC32 before streaming to client
- **Read Repair**: check CRC before repairing → **prevents bit-rot corruption from spreading**

### Graceful Degradation

| Failure | System Response |
|---------|----------------|
| 1 replica down | Quorum succeeds, hint stored, read repair on recovery |
| Raft minority partition | Majority elects new leader, minority catches up on heal |
| Gossip partition | Scorer deprioritizes dead nodes, writes fail → hints stored |
| All voters unreachable (non-voter) | Stale metadata retained, reads OK, new writes may fail |
| Disk full | `diskPressure` gossip flag → scorer routes away |
| Clock skew | HLC Update() maintains causality via logical counter |

---

## 8. Deep-Dive Q&A

### Q1: Cassandra is also peer-to-peer and has no control plane. Why does Umbral need one? What are the trade-offs, and is it worth it?

**The Cassandra approach:** Cassandra is fully peer-to-peer — every node is equal. Schema changes, token ring management, and failure detection all go through gossip. When you create a keyspace, the schema mutation propagates via gossip agreement. There is no single leader, no Raft, no quorum commit for metadata.

**The problem with pure gossip for metadata:** Gossip is eventually consistent, and "eventually" can be problematic for metadata:

1. **Schema conflicts** — In Cassandra, if two operators simultaneously create the same table with different column definitions on different nodes, both schemas propagate through gossip. The cluster ends up with conflicting schemas, and the operator must manually resolve it (the infamous "schema disagreement" bug). There is no arbiter to reject the second mutation.
2. **Token ownership ambiguity** — During node joins or decommissions, different Cassandra nodes may temporarily disagree about who owns which token range. Writes during this window can go to the wrong replicas, requiring streaming repair later.
3. **No linearizable metadata** — There is no way to guarantee that a metadata change is applied exactly once, atomically, across the cluster. All changes are best-effort propagation.

**Why Umbral adds a control plane:** Umbral introduces a small Raft-based control plane (3 voter nodes) specifically for metadata operations — bucket creation, node joins, range plan management. This gives:

1. **Linearizable metadata** — A `CreateBucket` is committed through Raft consensus. Two concurrent bucket creations with the same name will be serialized — one succeeds, the other sees it already exists. No conflicts, no manual resolution.
2. **Atomic topology changes** — When a node joins, the token assignment, range recomputation, and MOVING state transition all happen in a single Raft log entry. All nodes that observe this entry see the same topology. No window of ambiguity.
3. **Single source of truth** — The Raft FSM state is the definitive metadata. Nodes pull from it (directly or via gossip-accelerated polling), never push mutations that need reconciliation.

**The trade-offs:**

| | Cassandra (no CP) | Umbral (with CP) |
|---|---|---|
| Metadata availability | Available during any partition (AP) | Unavailable during voter-minority partition (CP) |
| Metadata consistency | Eventually consistent, conflicts possible | Linearizable, no conflicts |
| Operational complexity | Simpler (no leader concept) | Slightly more complex (leader election, voter management) |
| Single point of failure | None | Voter majority must be alive for metadata mutations |
| Schema safety | Manual conflict resolution needed | Impossible to create conflicting schemas |
| Node join safety | Temporary ownership ambiguity | Atomic, unambiguous ownership transitions |

**Is it worth it?** Yes, for three reasons:

1. **Metadata mutations are rare** — Bucket creation and node joins happen at most a few times per day. The latency overhead of Raft consensus (~5ms per commit) is negligible for rare operations.
2. **Data operations are unaffected** — Reads and writes go through the data plane (quorum replication on all nodes). The control plane is never on the hot path for file uploads/downloads.
3. **Correctness is non-negotiable** — A schema conflict or topology ambiguity can corrupt data or cause silent data loss. For a storage system, this is unacceptable. The small availability trade-off (metadata unavailable during voter-minority partition) is far preferable to data correctness issues.

The key insight: Umbral uses the right consensus mechanism for each type of data — Raft (strong, slow, rare) for metadata, quorum replication (tunable, fast, frequent) for file data.

---

### Q2: Where does Umbral sit on the CAP spectrum?

Umbral is a **hybrid CP+AP** system because the control plane and data plane make different CAP trade-offs:

**Control Plane → CP (Consistent + Partition-tolerant):** Raft requires a majority quorum to commit. During a network partition, the minority side cannot perform metadata mutations (bucket create, node join). Metadata availability is sacrificed for consistency. This is the correct choice because conflicting metadata (two different bucket definitions, two different range ownership plans) could cause data corruption.

**Data Plane → AP or CP depending on consistency level:**
- At CL=ONE: the system is **AP** — writes succeed as long as any one replica is reachable. Reads may return stale data.
- At CL=QUORUM: the system leans **CP** — writes require majority acks, reads overlap with writes (W+R > N), giving strong consistency for individual keys. But availability is reduced during partitions.
- At CL=ALL: the system is strictly **CP** — all replicas must ack, sacrificing all availability for maximum consistency.

**Practical example:** In a 3-voter, 6-node cluster, if a partition isolates 1 voter + 2 data nodes:
- Metadata mutations: **unavailable** on the minority side (1 voter can't form Raft quorum)
- Data reads at CL=ONE: **available** — the 2 data nodes can serve locally stored data
- Data writes at CL=QUORUM with RF=3: **depends** on whether the minority side has enough replicas for each key

**Non-voter resilience:** Non-voters cache metadata via `CPStateCache`. Even if all voters become unreachable, non-voters continue serving reads with stale (but previously valid) metadata. They just can't learn about new buckets or topology changes.

---

### Q3: How does Raft scale? What happens with hundreds of nodes?

The Raft layer does not need to scale with data volume — it only stores metadata. The FSM state consists of:
- Bucket definitions (~100 bytes per bucket)
- Node list (~200 bytes per node) with 256 tokens each
- Range plans (~100 bytes per range)

For a 100-node cluster: 100 nodes × 256 tokens = 25,600 entries in the hash ring. Total FSM state: ~5 MiB. `recomputeRanges()` runs in ~1ms. This is well within Raft's comfort zone.

For a 1,000-node cluster: 256K tokens, ~50 MiB FSM state, `recomputeRanges()` takes ~50ms. Still acceptable since node joins are rare (maybe a few per day).

**Why two separate Raft groups?** Schema and topology have different mutation rates. During a rolling restart (many node leaves/joins in quick succession), topology Raft is busy. If schema shared the same Raft group, a `CreateBucket` request would be queued behind all the topology mutations. Separating them ensures schema operations are never blocked by topology churn.

**Bottleneck analysis:** The actual limit is not Raft throughput (which can handle thousands of commits/second) but gossip convergence. With 1,000 nodes and fanout=3, a version update takes log₃(1000) ≈ 6 gossip rounds ≈ 6 seconds to reach all nodes. During this convergence window, some nodes may route writes to stale topologies, causing retry storms.

---

### Q4: What consistency semantics does Umbral actually provide? Is it linearizable?

**Metadata: Linearizable.** Raft guarantees that all metadata mutations are totally ordered and applied identically on all voters. A `CreateBucket` either succeeds atomically or fails. Two concurrent bucket creations with the same name are serialized by the Raft log.

**Data: NOT linearizable.** Data writes use quorum replication, which provides **regular register** semantics at best (with QUORUM writes + QUORUM reads). Two coordinators can concurrently accept QUORUM writes to the same key:
- Client A writes key K, reaches replicas {1, 2} → QUORUM met
- Client B writes key K, reaches replicas {2, 3} → QUORUM met
- Replica 2 has both versions. The one with the higher HLC timestamp wins (LWW).

This means the "losing" write is **silently discarded**. There is no conflict detection or notification.

**Why is this acceptable for file storage?** Files in Umbral are typically write-once: you upload a file, get a UUID file ID, and never overwrite it. Two clients uploading different files create different file IDs that hash to different keys — no conflict. The only overwrite is the manifest state transition (PENDING → COMMITTED), and this is serialized per file ID by the coordinator.

**Where it could be problematic:** If Umbral were extended to support mutable objects (like updating a file in-place), LWW would silently lose concurrent updates. In that scenario, vector clocks with client-side merge resolution (like Riak) or conditional writes (compare-and-set) would be needed.

---

### Q5: Why use an HLC instead of vector clocks or Lamport timestamps?

**Lamport timestamps** provide causal ordering but have no relationship to wall-clock time. Two events 10 minutes apart might get consecutive Lamport timestamps, making it impossible to determine "which happened more recently" in human terms. For LWW conflict resolution, you need a timestamp that approximates real time.

**Vector clocks** detect concurrent writes precisely (as opposed to "earlier" or "later"). They could return both versions to the client for manual resolution (like Riak's siblings). However:
1. They grow with the number of writers — for a cluster with 100 nodes, each vector clock has 100 entries
2. They require client-side merge logic, which adds application complexity
3. For immutable file storage, concurrent writes to the same key are rare and typically indicate a bug

**HLC (Hybrid Logical Clock)** combines the best of both: it uses the physical wall clock for rough time ordering, with a logical counter to break ties and maintain causality. The tuple `(physical_ms, logical, writer_id)` gives:
- Approximate real-time ordering (clients see recent writes win)
- Causal consistency (if A happens-before B, HLC(A) < HLC(B))
- Tolerance for clock skew (the logical counter compensates)
- Fixed size (24 bytes regardless of cluster size)

**Clock skew concern:** If one node's clock is 5 seconds ahead, its writes always win LWW conflicts against nodes with correct clocks. When NTP corrects the fast clock, the HLC logical counter ensures monotonicity — timestamps never go backward. Umbral accepts this trade-off because large clock skew is an operational issue (fix NTP), not a correctness issue (data is always eventually consistent).

---

### Q6: How does the FenceHeader prevent stale writes? What happens during topology transitions?

The `FenceHeader` is attached to every data plane RPC and contains:
```
{topology_version, range_epoch, range_id, coordinator_id}
```

**Why is it needed?** Without fencing, consider this scenario during a node join:
1. Old topology (v=5): key K maps to replicas {A, B, C}
2. New topology (v=6): key K maps to replicas {B, C, D} (A lost ownership, D gained it)
3. A coordinator still using v=5 sends PutObject to node A
4. Node A accepts the write, but it no longer owns key K — the data is now orphaned

**How fencing prevents this:** When replica B receives a PutObject with `topology_version=5`, it compares against its own topology version. If B already knows v=6 (learned via gossip), it rejects the write with `STALE_TOPOLOGY`. The coordinator catches this error, calls `RefreshTopology()`, rebuilds the hash ring with v=6, and retries with the correct replica set {B, C, D}.

**The ±1 tolerance:** Replicas accept writes with `topology_version >= current_version - 1`. This allows a 1-version lag, which is common during the gossip propagation window. Without this tolerance, every topology change would cause a storm of immediate rejections until all nodes fully converge.

**Range epoch:** Even within the same topology version, a range might go through multiple ownership transitions (e.g., STABLE → MOVING → STABLE). The `range_epoch` counter tracks these transitions, so writes to a range with a stale epoch are also rejected.

---

### Q7: What happens if the Hint Store overflows? Can data be lost?

**Hint capacity:** Each node stores up to 10,000 hints per target node. When the cap is reached, the oldest hints are evicted FIFO. Additionally, hints expire after a TTL (default 3 hours).

**Can data be lost from overflow/expiration?** From a single-key perspective: no. The quorum write already succeeded (2 of 3 acks). The data exists on at least QUORUM replicas. The hint was only for the one replica that missed the write. If the hint is evicted:
1. **Read repair** can catch it: when the key is read at QUORUM, the stale replica is detected and repaired
2. **Anti-entropy repair** will eventually catch it: the hourly Merkle tree comparison will find the missing key on the stale replica

**When is overflow a real problem?** If a node is down for longer than TTL AND none of its data is ever read AND anti-entropy repair is disabled/broken, then yes, replicas will be permanently under-replicated. This is an operational failure — monitors should alert on hint backlog and node downtime.

**Design strength:** The three-layer recovery model (hints → read repair → anti-entropy) means no single failure point causes permanent data loss. Each layer covers the blind spots of the previous one. The hint store is designed to handle the common case (short node outages) efficiently, while anti-entropy handles the uncommon case (long outages, expired hints) as a safety net.

---

### Q8: How does the LSM storage engine handle value separation? Why not just store everything in SSTables?

**The problem:** Umbral stores file chunks that are up to 256 KiB. During LSM compaction, SSTables at one level are merged into the next level. If large values are stored inline in SSTables, compaction must read and rewrite all 256 KiB values even though it only cares about key ordering — this is called **write amplification**.

**Value separation (WiscKey-inspired):** Values larger than 1 KiB are stored in a separate append-only **VLog** file. The SSTable only stores the key and a small pointer (file offset + length) to the VLog entry. During compaction, only keys and pointers are merged — the actual 256 KiB chunk data stays untouched in the VLog.

**Impact on write amplification:** In a 7-level LSM tree with 10x size ratio:
- Without value separation: write amplification ≈ 10× per level × 7 levels ≈ 70× worst case for large values
- With value separation: write amplification only applies to keys+pointers (~50 bytes each), not the full 256 KiB values. Effective amplification for data volume drops dramatically.

**Trade-off:** Reads become slightly more expensive — after finding the key in an SSTable (which tells you the VLog offset), you need an additional random read to the VLog. Umbral mitigates this with a 256 MiB block cache (16-shard LRU) that caches frequently accessed SSTable blocks.

**Why is this a good fit for Umbral?** File storage is write-heavy (many uploads) and values are large (256 KiB chunks). The WiscKey optimization directly targets this workload — it turns an expensive O(N × value_size) compaction into an O(N × pointer_size) compaction, making the storage engine orders of magnitude more efficient for large values.

---

### Q9: How would you deploy Umbral multi-region? What changes would be needed?

**Currently: Not supported.** Umbral uses a flat ring topology with no awareness of data centers, racks, or regions.

**Challenges for multi-region:**

1. **Raft latency** — Cross-region Raft commits require a round trip to the majority. US-East to EU-West is ~100ms one-way, so every metadata mutation would take ≥200ms. This is unacceptable for interactive operations.
2. **Replica placement** — The current hash ring picks the next N distinct nodes clockwise, regardless of location. With multi-region, you want replicas spread across regions for durability, but reads served locally for latency.
3. **Consistency levels** — Multi-region needs `LOCAL_QUORUM` (quorum within the local region, async to remote) vs `EACH_QUORUM` (quorum in every region).

**Required changes:**

1. **NetworkTopologyStrategy** — Replace the simple ring walk with a topology-aware placement strategy. Each node declares its `{region, rack}`. The ring walk picks one node per region, ensuring cross-region replication.
2. **Region-local Raft** — Run Raft only in a "control region" or use Raft learners in other regions for read-only metadata access. Metadata mutations go to the control region; other regions get async replication.
3. **LOCAL_QUORUM consistency level** — Count only local-region replicas for quorum. Writes replicate to remote regions asynchronously.
4. **Client-region routing** — Clients connect to local-region nodes. The SDK needs region-aware bootstrapping.

**Cassandra comparison:** Cassandra's multi-DC support is mature because it was designed peer-to-peer from day one — no leader, no central authority. Umbral's Raft dependency makes multi-region harder because you have to decide where the Raft leader lives. This is one of the genuine trade-offs of the control plane design.

---

### Q10: What is the Manifest GC and why is it needed?

**The problem:** When an upload fails midway (client disconnects, coordinator crashes, network error), the system may have:
- A `PENDING` manifest that was written at Step ① but never transitioned to `COMMITTED`
- Some orphan chunks that were written at Steps ②③ but never referenced by a completed manifest

Without cleanup, these orphan artifacts accumulate forever, wasting storage.

**How Manifest GC works:**
1. Every few minutes, the GC scans all manifests (key prefix `m/`) on the local node
2. For each `PENDING` or `FAILED` manifest older than a configurable TTL, it writes a **tombstone** (a special deletion marker with an HLC timestamp)
3. The tombstone is propagated to peer replicas via quorum write, so all replicas agree the manifest is deleted
4. The GC then scans for orphan chunks (key prefix `c/<bucket>/<fileID>/`) where the fileID matches the garbage-collected manifest, and deletes them

**Why tombstones instead of direct delete?** In a distributed system, simply deleting a key locally doesn't prevent it from being resurrected by a repair process. If Node A deletes a PENDING manifest but Node B still has it, the next anti-entropy repair would copy it back to Node A. By writing a tombstone with a higher HLC timestamp, the tombstone wins LWW conflict resolution everywhere. The tombstone itself is eventually compacted away during LSM compaction after a configurable grace period.

---

### Q11: How does speculative read work and when does it fire?

**Problem it solves:** In a distributed system, the tail latency (p99) is often dominated by a single slow replica. If you send one read and wait, a garbage collection pause or disk contention on that one node can add hundreds of milliseconds to the response.

**How it works in Umbral:**
1. The coordinator picks the "best" replica (ranked by HealthScorer based on gossip health and EWMA latency)
2. Sends `GetObject` to the best replica
3. Sets a **50ms timer**
4. If the best replica responds within 50ms → use its response, done
5. If the 50ms timer fires → send a parallel `GetObject` to the second-best replica
6. Use whichever response arrives first

**Why 50ms?** It's a tuning parameter. Too short → speculative reads fire on almost every request, doubling read traffic. Too long → doesn't help with tail latency. 50ms is chosen because normal reads complete in <10ms; a 50ms delay strongly signals that the first replica is having issues.

**When does it NOT fire?** For CL=ALL reads (must contact all replicas anyway) or when only one replica is available. Also, speculative reads are only for the full-object path, not for digest comparisons.

**Design strength:** This gives Umbral Cassandra-like rapid read protection (Cassandra calls this "speculative retry") without always paying double the read cost. It's a conditional hedge that only activates when something looks wrong.

---

### Q12: Why two rounds of manifest writes (PENDING → COMMITTED)? Can't you just write once?

**The problem with single-write manifests:** If the coordinator writes a manifest and then crashes before writing all chunks, the system has a manifest pointing to non-existent chunks. Any subsequent download would fail with missing chunk errors.

**How two-phase manifest solves this:**
1. **PENDING manifest** written first — says "I intend to upload this file, here's the metadata"
2. Chunks written
3. **COMMITTED manifest** replaces PENDING — says "all chunks exist, this file is complete and readable"

**Reader safety:** The download service only serves files with `COMMITTED` manifests. A `PENDING` manifest is invisible to readers. This means readers never see a half-uploaded file — either the file is fully there or it doesn't exist.

**Failure handling:**
- Crash after PENDING, before any chunks → Manifest GC cleans up the orphan PENDING manifest after TTL
- Crash after some chunks, before COMMITTED → GC cleans up PENDING manifest + orphan chunks
- Crash after COMMITTED → File is complete "and durable at QUORUM — no cleanup needed

**Analogy:** This is similar to a database transaction's write-ahead log: the `PENDING` manifest is like `BEGIN TRANSACTION`, chunks are the `INSERT` statements, and `COMMITTED` is like `COMMIT`. Anything without a `COMMIT` is rolled back by GC.

---

### Q13: What are the memory and disk overheads of background processes?

| Process | Memory | Disk | Network | CPU |
|---------|--------|------|---------|-----|
| Hint Scheduler | ~hint batch in flight (few MiB) | 10K hints/target × ~1KB each ≈ 10 MiB/target | gRPC per delivery batch | Negligible |
| Anti-Entropy Repair | 256-bucket Merkle tree ≈ 16 KiB/range | None (trees are computed in-memory) | Tree exchange + data streaming for divergent ranges | SHA-256 hashing |
| Manifest GC | Scan iterator (constant memory) | Tombstone writes (small) | Quorum propagation of tombstones | Manifest scanning |
| Topology Refresh | Hash ring copy (~MiB scale) | None | Snapshot fetch from voters (periodic) | Ring rebuild |
| LSM Compaction | SSTable block buffers (~64 MiB) | Temporary space for new SSTable during merge | None (local only) | Sequential read/write + merge sort |
| Gossip | Memberlist state (~few KiB/node) | None | UDP probes (~100 bytes each, every ~1s) | Negligible |
| Bootstrap | Streaming buffers (~few MiB) | Data being received (can be GBs) | Full range data transfer | Data ingestion |
| CPStateCache | Cached snapshot (~few MiB) | None | gRPC poll to voters | Negligible |

**Key insight:** All background processes are designed to be **self-limiting** — they have concurrency caps, pacing delays, and bounded memory usage. This prevents any single background task from starving the data path of resources.

---

### Q14: How does Umbral handle a split-brain between gossip and Raft?

**Scenario:** Gossip says Node X is dead, but Raft says Node X is still part of the topology (it hasn't been decommissioned).

**What happens:**
1. **Gossip marks X as dead** → HealthScorer deprioritizes X → coordinators route away from X for reads → writes to X fail → hints stored
2. **Raft topology still includes X** → the hash ring still shows X as an owner of certain ranges → coordinators still try to write to X (but circuit breaker + hint handoff handle the failure)
3. **When X recovers** → gossip marks it alive → hints delivered → data converges

**No conflict exists** because gossip and Raft serve different purposes:
- Gossip: "Is this node reachable right now?" (liveness, ephemeral)
- Raft: "Is this node part of the cluster?" (membership, durable)

A node can be in the Raft cluster but temporarily unreachable (gossip sees it as dead). This is normal — it's a transient failure, not a membership change. Only an explicit `DecommissionNode` removes a node from Raft.

**What if a node is permanently dead but never decommissioned?** The node stays in the topology forever, wasting RF capacity (one replica slot is always "failed" for ranges it owns). An operator should decommission it. Umbral could add auto-decommission after a configurable timeout, but this is risky — premature auto-decommission during a long network partition could reduce replication factor below safe levels.

---

### Q15: If you were to redesign Umbral from scratch, what would you change?

1. **Add multi-region support from day one** — NetworkTopologyStrategy, LOCAL_QUORUM, and regional Raft groups. Retrofitting multi-region is painful because the ring abstraction, consistency levels, and gossip all need changes.

2. **Use etcd or CockroachDB for the control plane** — While embedded Raft reduces operational complexity, it limits the control plane to 3-5 nodes. An external metadata store would scale better and provide transactional metadata operations.

3. **Add per-key conditional writes (CAS)** — LWW is fine for immutable files, but future features (mutable objects, directory listings) would need compare-and-set to avoid silent data loss on concurrent updates.

4. **Implement erasure coding as an alternative to full replication** — RF=3 means 3× storage overhead. Erasure coding (e.g., Reed-Solomon 4+2) provides equivalent durability at 1.5× overhead, at the cost of higher CPU for encoding/decoding and more complex repair.

5. **Add Prometheus metrics and OpenTelemetry tracing** — The current system relies on structured logging. Production-grade observability requires time-series metrics for latency percentiles, replication lag, compaction throughput, and hint backlog, plus distributed tracing for request lifecycle visibility.

6. **Implement client-side request deduplication** — Without idempotency tokens, a retried upload after a timeout may create two copies of the same file (different UUIDs). A client-generated request ID with server-side dedup would give exactly-once upload semantics.