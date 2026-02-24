// Package main provides the umbral-admin CLI for interacting with
// an Umbral cluster. It supports creating buckets, joining nodes,
// decommissioning nodes, and querying cluster status.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/anthanhphan/umbral/api/gen/umbral/v1"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "create-bucket":
		cmdCreateBucket(args)
	case "get-bucket":
		cmdGetBucket(args)
	case "join":
		cmdJoinNode(args)
	case "decommission":
		cmdDecommissionNode(args)
	case "status":
		cmdStatus(args)
	case "help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`umbral-admin - Umbral cluster administration tool

Usage:
  umbral-admin <command> [flags]

Commands:
  create-bucket  Create a new bucket
  get-bucket     Get bucket definition
  join             Join a node to the cluster
  decommission     Decommission a node from the cluster
  status           Show cluster topology status
  help             Show this help

Flags:
  -addr    gRPC address of an Umbral node (default: localhost:9000)`)
}

func dial(addr string) *grpc.ClientConn {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("failed to create client for %s: %v", addr, err)
	}
	return conn
}

func cmdCreateBucket(args []string) {
	fs := flag.NewFlagSet("create-bucket", flag.ExitOnError)
	addr := fs.String("addr", "localhost:9000", "gRPC address")
	name := fs.String("name", "", "Bucket name (required)")
	rf := fs.Uint("rf", 3, "Replication factor")
	_ = fs.Parse(args)

	if *name == "" {
		log.Fatal("--name is required")
	}

	conn := dial(*addr)
	// connection will be closed on exit

	client := pb.NewSchemaServiceClient(conn)

	resp, err := client.CreateBucket(context.Background(), &pb.CreateBucketRequest{
		Name:              *name,
		ReplicationFactor: uint32(*rf),
	})
	if err != nil {
		_ = conn.Close()
		log.Fatalf("create bucket failed: %v", err)
	}

	fmt.Printf("Bucket %q created (schema_version=%d)\n", *name, resp.SchemaVersion)
}

func cmdGetBucket(args []string) {
	fs := flag.NewFlagSet("get-bucket", flag.ExitOnError)
	addr := fs.String("addr", "localhost:9000", "gRPC address")
	name := fs.String("name", "", "Bucket name (required)")
	_ = fs.Parse(args)

	if *name == "" {
		log.Fatal("--name is required")
	}

	conn := dial(*addr)
	// connection will be closed on exit

	client := pb.NewSchemaServiceClient(conn)
	resp, err := client.GetBucket(context.Background(), &pb.GetBucketRequest{
		Name: *name,
	})
	if err != nil {
		_ = conn.Close()
		log.Fatalf("get bucket failed: %v", err)
	}

	data, err := json.MarshalIndent(resp.Bucket, "", "  ")
	if err != nil {
		log.Fatalf("marshal bucket: %v", err)
	}
	fmt.Println(string(data))
}

func cmdJoinNode(args []string) {
	fs := flag.NewFlagSet("join", flag.ExitOnError)
	addr := fs.String("addr", "localhost:9000", "gRPC address of CP leader")
	nodeAddr := fs.String("node-addr", "", "Node gRPC address (required)")
	numTokens := fs.Uint("num-tokens", 8, "Number of virtual tokens")
	_ = fs.Parse(args)

	if *nodeAddr == "" {
		log.Fatal("--node-addr is required")
	}

	conn := dial(*addr)
	// connection will be closed on exit

	client := pb.NewTopologyServiceClient(conn)
	resp, err := client.JoinNode(context.Background(), &pb.JoinNodeRequest{
		Address:   *nodeAddr,
		NumTokens: uint32(*numTokens),
	})
	if err != nil {
		_ = conn.Close()
		log.Fatalf("join failed: %v", err)
	}

	fmt.Printf("Node %q joined (topology_version=%d)\n",
		resp.NodeId, resp.TopologyVersion)
}

func cmdDecommissionNode(args []string) {
	fs := flag.NewFlagSet("decommission", flag.ExitOnError)
	addr := fs.String("addr", "localhost:9000", "gRPC address")
	nodeID := fs.String("node-id", "", "Node ID to decommission (required)")
	_ = fs.Parse(args)

	if *nodeID == "" {
		log.Fatal("--node-id is required")
	}

	conn := dial(*addr)
	// connection will be closed on exit

	client := pb.NewTopologyServiceClient(conn)
	resp, err := client.DecommissionNode(context.Background(), &pb.DecommissionNodeRequest{
		NodeId: *nodeID,
	})
	if err != nil {
		_ = conn.Close()
		log.Fatalf("decommission failed: %v", err)
	}

	fmt.Printf("Node %q decommissioning (topology_version=%d)\n",
		*nodeID, resp.TopologyVersion)
}

func cmdStatus(args []string) {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	addr := fs.String("addr", "localhost:9000", "gRPC address")
	_ = fs.Parse(args)

	conn := dial(*addr)
	// connection will be closed on exit

	client := pb.NewTopologyServiceClient(conn)
	resp, err := client.PullTopology(context.Background(), &pb.PullTopologyRequest{
		SinceTopologyVersion: 0,
	})
	if err != nil {
		_ = conn.Close()
		log.Fatalf("pull topology failed: %v", err)
	}

	snap := resp.Snapshot
	if snap == nil {
		fmt.Println("No topology available")
		return
	}

	fmt.Printf("Topology Version: %d\n", snap.TopologyVersion)
	fmt.Printf("Nodes (%d):\n", len(snap.Nodes))
	for _, n := range snap.Nodes {
		fmt.Printf("  %-20s %-25s %-10s (%d tokens)\n",
			n.NodeId, n.Address, n.State, len(n.Tokens))
	}
	fmt.Printf("\nRanges (%d):\n", len(snap.Ranges))
	for _, r := range snap.Ranges {
		fmt.Printf("  %-20s (%d, %d] epoch=%d state=%s owners=%v\n",
			r.RangeId, r.StartTokenExclusive, r.EndTokenInclusive,
			r.RangeEpoch, r.State, r.OwnersCurrent)
	}
}
