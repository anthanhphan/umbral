// Package bootstrap provides the unified Umbral node application bootstrap.
//
// A single binary serves both metadata consensus (when configured as a
// Raft voter) and data operations (all nodes). The key abstraction is
// the MetadataSource interface: voter nodes read from local Raft FSM,
// non-voter nodes poll voters via gRPC (CPStateCache).
package bootstrap

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/anthanhphan/gosdk/logger"
	"google.golang.org/grpc"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
	"github.com/anthanhphan/umbral/internal/bootstrap/config"
	"github.com/anthanhphan/umbral/internal/common/constants"
	"github.com/anthanhphan/umbral/internal/common/hlc"
	cpi "github.com/anthanhphan/umbral/internal/controlplane/adapters/inbound/grpc"
	"github.com/anthanhphan/umbral/internal/controlplane/adapters/outbound/raft"
	"github.com/anthanhphan/umbral/internal/controlplane/adapters/outbound/state"
	cpservices "github.com/anthanhphan/umbral/internal/controlplane/core/services"
	dpgrpc "github.com/anthanhphan/umbral/internal/dataplane/adapters/inbound/grpc"
	"github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/connpool"
	hintstore "github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/hintstore"
	dpstate "github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/state"
	engine "github.com/anthanhphan/umbral/internal/dataplane/adapters/outbound/storage/engine"
	common "github.com/anthanhphan/umbral/internal/dataplane/core/domain"
	"github.com/anthanhphan/umbral/internal/dataplane/core/ports"
	dpbootstrap "github.com/anthanhphan/umbral/internal/dataplane/core/services/bootstrap"
	dpcoord "github.com/anthanhphan/umbral/internal/dataplane/core/services/coordinator"
	dphealth "github.com/anthanhphan/umbral/internal/dataplane/core/services/health"
	dprepair "github.com/anthanhphan/umbral/internal/dataplane/core/services/repair"
	dpreplica "github.com/anthanhphan/umbral/internal/dataplane/core/services/replica"
	dprouting "github.com/anthanhphan/umbral/internal/dataplane/core/services/routing"
	"github.com/anthanhphan/umbral/pkg/gossip"
	"github.com/anthanhphan/umbral/pkg/server"
	"github.com/anthanhphan/umbral/pkg/tracing"
)

// versionTracker exposes cluster metadata versions for gossip protocol.
// Used by the gossip version callback to detect stale replicas.
type versionTracker interface {
	GetSchemaVersion() uint64
	GetTopologyVersion() uint64
	RefreshSchema() error
	RefreshTopology() error
}

// topologySource provides topology snapshots and on-demand refresh.
// Used by the routerRefresher and the topology refresh loop.
type topologySource interface {
	ports.TopologySnapshotProvider
	RefreshTopology() error
	EnsureTopologyVersion(minVersion uint64) error
}

// clusterMeta composes all metadata capabilities needed by the bootstrap layer.
// Both RaftMetadataSource and CacheMetadataSource satisfy this interface.
// Individual consumers receive only the narrow interface they need.
type clusterMeta interface {
	versionTracker
	topologySource
	ports.NodeResolver
	ports.SchemaProvider
	ports.SchemaRefresher
	ports.ReplicaTopology
	IsAlive(nodeID string) bool
}

// Server is the unified Umbral node application.
type Server struct {
	cfg          *config.Config
	engine       *engine.Engine
	multiRaft    *raft.MultiRaftManager // nil for non-voter (multi-raft mode)
	cpCache      *dpstate.CPStateCache  // nil for voter
	meta         clusterMeta
	gossip       *gossip.GossipAgent
	hintStore    *hintstore.HintStore
	hintSched    *hintstore.Scheduler
	repairCoord  *dprepair.RepairCoordinator
	manifestGC   *dpcoord.ManifestGC
	coord        *dpcoord.Coordinator        // quorum coordinator (has lifecycle context)
	transport    *connpool.ConnPool          // connection pool (outbound adapter)
	merkleServer *dpgrpc.MerkleServiceServer // Merkle tree cache + write hook
	bootstrap    *dpbootstrap.BootstrapCoordinator
	grpcServer   *grpc.Server
	stopCh       chan struct{} // shutdown signal for background goroutines
}

// NewServer creates and initializes a new Umbral node.
// If cfg.Raft is set, the node participates in Raft consensus (voter).
// Otherwise, it runs as a data-only node polling voters for metadata (non-voter).
func NewServer(cfg *config.Config) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	app := &Server{
		cfg:    cfg,
		stopCh: make(chan struct{}),
	}

	// ---------------------------------------------------------------
	// 1. Storage engine
	// ---------------------------------------------------------------
	if err := app.initStorage(cfg); err != nil {
		app.cleanup()
		return nil, err
	}

	// ---------------------------------------------------------------
	// 2. HLC clock
	// ---------------------------------------------------------------
	clock := hlc.NewClock(cfg.Server.NodeID)

	// ---------------------------------------------------------------
	// 3. MetadataSource — voter (Raft) or non-voter (CPStateCache)
	// ---------------------------------------------------------------
	if err := app.initMetadata(cfg); err != nil {
		app.cleanup()
		return nil, err
	}

	// ---------------------------------------------------------------
	// 4. Health scorer + router
	// ---------------------------------------------------------------
	scorer := dphealth.NewScorer()
	router := dprouting.NewRouter(scorer)

	// ---------------------------------------------------------------
	// 5. Gossip — rate-limit version-triggered refreshes
	// ---------------------------------------------------------------
	if err := app.initGossip(cfg, scorer); err != nil {
		app.cleanup()
		return nil, err
	}

	// ---------------------------------------------------------------
	// 6. Coordinator
	// Both voter and non-voter get a TopologyRefresher.
	//   - Non-voter: CPStateCache refreshes from voters
	//   - Voter: routerRefresher re-reads from local FSM immediately
	// ---------------------------------------------------------------
	resolver := app.meta // RaftMetadataSource/CacheMetadataSource implement NodeResolver directly
	transport := connpool.NewConnPool(cfg.Server.NodeID, resolver, scorer)
	coord := dpcoord.NewCoordinator(cfg.Server.NodeID, clock, router, transport, scorer)
	coord.SetTopologyRefresher(&routerRefresher{meta: app.meta, router: router})
	app.coord = coord
	app.transport = transport

	// ---------------------------------------------------------------
	// 7. Hint store
	// ---------------------------------------------------------------
	hintsDir := cfg.Server.DataDir + "/hints"
	ttl := time.Duration(cfg.Hints.TTLHours) * time.Hour
	hintStore, err := hintstore.NewHintStore(hintsDir, ttl)
	if err != nil {
		app.cleanup()
		return nil, fmt.Errorf("init hints: %w", err)
	}
	app.hintStore = hintStore

	// ---------------------------------------------------------------
	// 8. gRPC server + services
	// ---------------------------------------------------------------
	app.initGRPCServer(cfg, clock, router, transport, coord, hintStore)

	// ---------------------------------------------------------------
	// 9. Background schedulers
	// ---------------------------------------------------------------
	deliveryInterval := time.Duration(cfg.Hints.DeliverySeconds) * time.Second
	app.hintSched = hintstore.NewScheduler(hintStore, scorer, resolver, deliveryInterval)
	// Share coordinator's conn pool (with TLS + circuit breakers) for hints.
	app.hintSched.SetConnProvider(transport)

	repairInterval := time.Duration(cfg.Repair.IntervalHours) * time.Hour
	app.repairCoord = dprepair.NewRepairCoordinator(cfg.Server.NodeID, app.meta, app.meta, resolver, repairInterval)
	app.repairCoord.SetConnProvider(transport)

	// ---------------------------------------------------------------
	// 10. Topology refresh loop
	// Periodically syncs topology, evicts stale connections.
	// ---------------------------------------------------------------
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-app.stopCh:
				return
			case <-ticker.C:
				snap := app.meta.GetTopologySnapshot()
				if snap == nil {
					continue
				}
				router.UpdateTopology(snap)
				app.gossip.UpdateMeta(app.meta.GetSchemaVersion(), app.meta.GetTopologyVersion())
				transport.CleanupStale()

				// Evict connections for decommissioned nodes
				activeNodes := make(map[string]bool)
				for _, n := range snap.Nodes {
					activeNodes[n.NodeId] = true
				}
				transport.EvictRemovedNodes(activeNodes)
			}
		}
	}()

	gcAdapter := connpool.NewManifestGCAdapter(coord, router, cfg.Server.NodeID)
	storagePort := engine.NewStorageAdapter(app.engine)
	app.manifestGC = dpcoord.NewManifestGC(storagePort, cfg.Server.NodeID, clock, dpcoord.ManifestGCConfig{}, gcAdapter)

	mode := "non-voter"
	if cfg.IsVoter() {
		mode = "voter"
	}
	logger.Infow("Umbral node initialized",
		"node_id", cfg.Server.NodeID,
		"mode", mode,
		"grpc_addr", cfg.Server.GRPCAddr,
	)

	return app, nil
}

// Run starts the node and blocks until shutdown.
func (a *Server) Run() error {
	a.hintSched.Start()
	a.repairCoord.Start()
	a.manifestGC.Start()

	// Start bootstrap coordinator for JOINING nodes.
	// Uses coordinator's conn pool to stream from NORMAL owners.
	bootstrapCoord := dpbootstrap.NewBootstrapCoordinator(
		a.cfg.Server.NodeID,
		engine.NewStorageAdapter(a.engine),
		a.transport,
		a.meta, // implements TopologySnapshotProvider directly
	)
	bootstrapCoord.Start()
	a.bootstrap = bootstrapCoord

	// ---------------------------------------------------------------
	// 11. Auto-join: bootstrap node adds peers to Raft cluster
	// ---------------------------------------------------------------
	if a.cfg.IsVoter() && a.cfg.Raft.Bootstrap && len(a.cfg.Raft.Peers) > 0 {
		go a.autoJoinPeers()
	}

	logger.Infow("node listening", "addr", a.cfg.Server.GRPCAddr)
	serveErr := server.Serve(a.grpcServer, a.cfg.Server.GRPCAddr, func() {
		if a.hintStore != nil {
			if err := a.hintStore.Flush(); err != nil {
				logger.Errorw("shutdown: hint flush failed", "error", err)
			} else {
				logger.Info("shutdown: hints flushed to disk")
			}
		}
	})

	// Signal background goroutines to stop
	close(a.stopCh)

	// Shutdown in reverse init order
	if a.bootstrap != nil {
		a.bootstrap.Stop()
	}
	a.manifestGC.Stop()
	a.repairCoord.Stop()
	a.hintSched.Stop()
	_ = a.gossip.Shutdown()
	if a.coord != nil {
		a.coord.Stop()
	}
	if a.cpCache != nil {
		a.cpCache.Stop()
	}
	if a.multiRaft != nil {
		_ = a.multiRaft.Shutdown()
	}
	_ = a.engine.Close()
	return serveErr
}

// autoJoinPeers runs on the bootstrap node. It waits until the local node
// becomes leader on both Raft groups, then adds each configured peer as a
// voter. Topology raft address is derived by incrementing the schema raft
// port by 1 (matching the auto-derive convention in config).
func (a *Server) autoJoinPeers() {
	if a.multiRaft == nil {
		return
	}

	// Wait for this node to become leader on both groups.
	for {
		select {
		case <-a.stopCh:
			return
		default:
		}
		if a.multiRaft.SchemaRaft().IsLeader() && a.multiRaft.TopologyRaft().IsLeader() {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	logger.Infow("auto-join: bootstrap node is leader, adding peers")

	for _, peer := range a.cfg.Raft.Peers {
		schemaAddr := peer.RaftAddr
		topologyAddr := deriveTopologyAddr(peer.RaftAddr)

		logger.Infow("auto-join: adding peer",
			"peer_id", peer.NodeID,
			"schema_addr", schemaAddr,
			"topology_addr", topologyAddr,
		)

		if err := a.multiRaft.AddVoter(peer.NodeID, schemaAddr, topologyAddr); err != nil {
			logger.Errorw("auto-join: failed to add peer", "peer_id", peer.NodeID, "error", err.Error())
		} else {
			logger.Infow("auto-join: peer added successfully", "peer_id", peer.NodeID)
		}
	}

	// Register all nodes (self + peers) in the topology FSM.
	// Without this, the router has no nodes to route data writes to.
	topologyConsensus := raft.NewConsensusAdapter(a.multiRaft.TopologyRaft())
	topologyReader := state.NewStateReaderAdapter(a.multiRaft.TopologyFSM())
	topoSvc := cpservices.NewTopologyService(topologyConsensus, topologyReader)

	// Register self
	selfAddr := a.cfg.Server.GRPCAddr
	if selfAddr == "0.0.0.0:9000" {
		// Use the hostname from raft bind addr for advertisable address
		host, _, _ := net.SplitHostPort(a.cfg.Raft.BindAddr)
		selfAddr = net.JoinHostPort(host, "9000")
	}
	logger.Infow("auto-join: registering self in topology", "node_id", a.cfg.Server.NodeID, "addr", selfAddr)
	if ver, err := topoSvc.JoinNode(context.Background(), a.cfg.Server.NodeID, selfAddr, 256); err != nil {
		logger.Errorw("auto-join: failed to register self", "error", err.Error())
	} else {
		logger.Infow("auto-join: self registered", "topology_version", ver)
	}

	// Register peers
	for _, peer := range a.cfg.Raft.Peers {
		// Derive gRPC address from raft address (same host, port 9000)
		host, _, _ := net.SplitHostPort(peer.RaftAddr)
		peerGRPC := net.JoinHostPort(host, "9000")
		logger.Infow("auto-join: registering peer in topology", "node_id", peer.NodeID, "addr", peerGRPC)
		if ver, err := topoSvc.JoinNode(context.Background(), peer.NodeID, peerGRPC, 256); err != nil {
			logger.Errorw("auto-join: failed to register peer", "peer_id", peer.NodeID, "error", err.Error())
		} else {
			logger.Infow("auto-join: peer registered", "peer_id", peer.NodeID, "topology_version", ver)
		}
	}

	// Finalize all MOVING ranges — on a fresh cluster there is no data to
	// migrate, so we can immediately transition MOVING → STABLE. Without
	// this, the hash ring's replica assignments won't match the range plan
	// owners, causing "not an owner" errors on writes.
	if finalized, err := topoSvc.FinalizeAllMovingRanges(context.Background()); err != nil {
		logger.Errorw("auto-join: failed to finalize ranges", "error", err.Error())
	} else if finalized > 0 {
		logger.Infow("auto-join: finalized MOVING ranges", "count", finalized)
	}
}

// deriveTopologyAddr takes a raft address like "node-2:9001" and returns
// the topology raft address with port+1 (e.g., "node-2:9002").
func deriveTopologyAddr(addr string) string {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return addr
	}
	return net.JoinHostPort(host, strconv.Itoa(port+1))
}

// cleanup releases resources during failed initialization.
func (a *Server) cleanup() {
	if a.gossip != nil {
		_ = a.gossip.Shutdown()
	}
	if a.coord != nil {
		a.coord.Stop()
	}
	if a.cpCache != nil {
		a.cpCache.Stop()
	}
	if a.multiRaft != nil {
		_ = a.multiRaft.Shutdown()
	}
	if a.engine != nil {
		_ = a.engine.Close()
	}
}

func (a *Server) initStorage(cfg *config.Config) error {
	eng, err := engine.NewEngine(cfg.Storage.Dir, engine.EngineConfig{
		BlockCacheSizeMB:    cfg.Storage.BlockCacheSizeMB,
		MemtableFlushSizeMB: cfg.Storage.MemtableFlushSizeMB,
		CompactionStrategy:  cfg.Storage.CompactionStrategy,
	})
	if err != nil {
		return fmt.Errorf("init storage: %w", err)
	}
	a.engine = eng
	return nil
}

func (a *Server) initMetadata(cfg *config.Config) error {
	if cfg.IsVoter() {
		schemaCfg := cfg.SchemaRaftConfig()
		topoCfg := cfg.TopologyRaftConfig()

		multiRaft, err := raft.NewMultiRaftManager(raft.MultiRaftConfig{
			NodeID:           cfg.Server.NodeID,
			Bootstrap:        cfg.Raft.Bootstrap,
			SchemaBindAddr:   schemaCfg.BindAddr,
			SchemaDataDir:    schemaCfg.DataDir,
			TopologyBindAddr: topoCfg.BindAddr,
			TopologyDataDir:  topoCfg.DataDir,
		})
		if err != nil {
			return fmt.Errorf("init multi-raft: %w", err)
		}
		a.multiRaft = multiRaft
		a.meta = raft.NewMultiRaftMetadataSource(multiRaft)
	} else {
		if len(cfg.Metadata.VoterAddrs) == 0 {
			return fmt.Errorf("metadata.voter_addrs required for non-voter nodes")
		}
		pollInterval := time.Duration(cfg.Metadata.PollInterval) * time.Second
		cpCache := dpstate.NewCPStateCache(cfg.Metadata.VoterAddrs, pollInterval, cfg.Server.DataDir+"/cpcache")
		cpCache.Start()
		a.cpCache = cpCache
		a.meta = dpstate.NewCacheMetadataSource(cpCache)
	}
	return nil
}

func (a *Server) initGossip(cfg *config.Config, scorer *dphealth.Scorer) error {
	var refreshMu sync.Mutex
	var lastRefreshSchema, lastRefreshTopo time.Time
	gossipAgent, err := gossip.NewGossipAgent(gossip.Config{
		NodeID:              cfg.Server.NodeID,
		BindAddr:            cfg.Gossip.BindAddr,
		BindPort:            cfg.Gossip.Port,
		Seeds:               cfg.Gossip.Seeds,
		LeaveTimeoutSeconds: cfg.Gossip.LeaveTimeoutSeconds,
		OnVersion: func(schemaVer, topoVer uint64) {
			now := time.Now()
			refreshMu.Lock()
			shouldRefreshSchema := schemaVer > a.meta.GetSchemaVersion() && now.Sub(lastRefreshSchema) > constants.RefreshMinInterval
			shouldRefreshTopo := topoVer > a.meta.GetTopologyVersion() && now.Sub(lastRefreshTopo) > constants.RefreshMinInterval
			if shouldRefreshSchema {
				lastRefreshSchema = now
			}
			if shouldRefreshTopo {
				lastRefreshTopo = now
			}
			refreshMu.Unlock()

			if shouldRefreshSchema {
				go func() { _ = a.meta.RefreshSchema() }()
			}
			if shouldRefreshTopo {
				go func() { _ = a.meta.RefreshTopology() }()
			}
		},
		OnHealth: func(nodeID string, overloaded, diskPressure bool) {
			scorer.UpdateHealth(nodeID, overloaded, diskPressure)
		},
	})
	if err != nil {
		return fmt.Errorf("init gossip: %w", err)
	}
	a.gossip = gossipAgent
	return nil
}

func (a *Server) initGRPCServer(
	cfg *config.Config,
	clock *hlc.Clock,
	router *dprouting.Router,
	transport *connpool.ConnPool,
	coord *dpcoord.Coordinator,
	hintStore *hintstore.HintStore,
) {
	var serverOpts []grpc.ServerOption

	unaryInterceptors := []grpc.UnaryServerInterceptor{
		tracing.UnaryServerInterceptor(),
	}
	streamInterceptors := []grpc.StreamServerInterceptor{
		tracing.StreamServerInterceptor(),
	}

	rl := server.NewRateLimiter(cfg.Limits.MaxConcurrentUploads)
	streamInterceptors = append(streamInterceptors, rl.StreamServerInterceptor())

	serverOpts = append(serverOpts,
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
		// Restrict HTTP/2 Bandwidth-Delay Product auto-tuning buffers to prevent
		// the OS/gRPC receiver from unconditionally dumping huge chunks (like 500MB)
		// into RAM while the application disk writes are constrained.
		grpc.InitialWindowSize(8*1024*1024),      // 8MB per stream
		grpc.InitialConnWindowSize(16*1024*1024), // 16MB per connection
		grpc.MaxRecvMsgSize(10*1024*1024),        // 10MB max individual protobuf
	)

	a.grpcServer = grpc.NewServer(serverOpts...)

	replicaSvc := dpgrpc.NewReplicaHandler(
		dpreplica.NewReplicaService(engine.NewStorageAdapter(a.engine), cfg.Server.NodeID, a.meta), // resolver is meta inside NewServer
	)
	pb.RegisterReplicaServiceServer(a.grpcServer, replicaSvc)
	transport.SetLocalReplica(replicaSvc)

	if cfg.IsVoter() && a.multiRaft != nil {
		// Multi-Raft: separate consensus adapters per shard
		schemaConsensus := raft.NewConsensusAdapter(a.multiRaft.SchemaRaft())

		topologyConsensus := raft.NewConsensusAdapter(a.multiRaft.TopologyRaft())
		// Topology state reader also needs schema info (CountActiveNodes reads from Nodes).
		// Use the topology FSM's state reader which has nodes.
		topologyReader := state.NewStateReaderAdapter(a.multiRaft.TopologyFSM())
		// Schema state reader reads buckets/schema version from the schema FSM.
		schemaReader := state.NewStateReaderAdapter(a.multiRaft.SchemaRaft().FSM())

		topologyCore := cpservices.NewTopologyService(topologyConsensus, topologyReader)
		schemaCore := cpservices.NewSchemaService(schemaConsensus, schemaReader, topologyReader) // schema reads + topology validation
		membershipCore := cpservices.NewMembershipService(schemaConsensus)                       // membership ops go via schema raft for simplicity

		// Extract gRPC port for leader forwarding
		_, grpcPort, err := net.SplitHostPort(cfg.Server.GRPCAddr)
		if err != nil || grpcPort == "" {
			panic(fmt.Sprintf("invalid server.grpc_addr %q: cannot extract port", cfg.Server.GRPCAddr))
		}
		pool := cpi.NewLeaderConnPool(grpcPort)

		schemaSvc := cpi.NewSchemaHandler(schemaCore, schemaConsensus, pool)
		pb.RegisterSchemaServiceServer(a.grpcServer, schemaSvc)

		topoSvc := cpi.NewTopologyHandler(topologyCore, topologyConsensus, pool)
		pb.RegisterTopologyServiceServer(a.grpcServer, topoSvc)

		memberSvc := cpi.NewMembershipHandler(membershipCore, schemaConsensus, pool)
		pb.RegisterMembershipServiceServer(a.grpcServer, memberSvc)
	} else {
		schemaProxy := dpgrpc.NewProxyServer(a.cpCache)
		pb.RegisterSchemaServiceServer(a.grpcServer, schemaProxy)
	}

	fileSvc := dpgrpc.NewFileServiceServer(coord, router, a.meta, clock, cfg.Server.NodeID, hintStore, uint32(cfg.Storage.DefaultChunkSizeBytes))
	pb.RegisterFileServiceServer(a.grpcServer, fileSvc)

	hintSvc := dpgrpc.NewHintServiceServer(hintStore, cfg.Server.NodeID, func(ctx context.Context, rec *pb.ObjectRecord) error {
		applied, err := a.engine.Put(
			common.CompositeKey(rec.Key),
			rec.Value, rec.Version, rec.ValueHash, rec.ValueCrc32, rec.IsTombstone,
		)
		if err != nil {
			return err
		}
		if !applied {
			return fmt.Errorf("stale hint")
		}
		return nil
	})
	pb.RegisterHintServiceServer(a.grpcServer, hintSvc)

	pb.RegisterStreamServiceServer(a.grpcServer, dpgrpc.NewStreamServiceServer(a.engine, cfg.Server.NodeID))
	merkleServer := dpgrpc.NewMerkleServiceServer(a.engine)
	pb.RegisterMerkleServiceServer(a.grpcServer, merkleServer)
	a.merkleServer = merkleServer
}

// routerRefresher implements TopologyRefresher for both voter and non-voter nodes.
// Voter nodes get topology refresh on stale topology retries.
//   - Non-voter: meta.RefreshTopology() polls the voter via gRPC
//   - Voter: meta.RefreshTopology() is no-op, but router gets fresh FSM snapshot
type routerRefresher struct {
	meta   topologySource
	router *dprouting.Router
}

func (r *routerRefresher) RefreshTopology() error {
	// For non-voter: pull latest from CP. For voter: no-op (FSM is authoritative).
	if err := r.meta.RefreshTopology(); err != nil {
		return err
	}
	// Always re-read from MetadataSource and push to router immediately
	snap := r.meta.GetTopologySnapshot()
	r.router.UpdateTopology(snap)
	return nil
}

func (r *routerRefresher) EnsureTopologyVersion(minVersion uint64) error {
	if err := r.meta.EnsureTopologyVersion(minVersion); err != nil {
		return err
	}
	snap := r.meta.GetTopologySnapshot()
	r.router.UpdateTopology(snap)
	return nil
}
