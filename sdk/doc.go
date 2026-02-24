// Package sdk provides a Go client for the Umbral distributed storage system.
//
// # Quick Start
//
//	client, err := sdk.NewClient(
//	    []string{"node1:9000", "node2:9000", "node3:9000"},
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer client.Close()
//
// # Multi-Node Failover
//
// The client maintains individual connections to each data node. Operations
// are distributed using round-robin load balancing. If a node fails, the
// operation is automatically retried on the next healthy node.
//
//	client, err := sdk.NewClient(
//	    []string{"node1:9000", "node2:9000", "node3:9000"},
//	    sdk.WithHealthCheckInterval(15 * time.Second),
//	    sdk.WithMaxRetries(3),
//	)
//
// # Bucket Operations
//
//	client.CreateBucket(ctx, "photos", sdk.WithReplicationFactor(3))
//	client.GetBucket(ctx, "photos")
//	client.AlterBucket(ctx, "photos", 100 * 1024 * 1024) // update max file size
//	client.DropBucket(ctx, "photos")
//
// # File Operations
//
//	// Upload from io.Reader (streaming)
//	result, err := client.Upload(ctx, "photos", file)
//
//	// Upload from []byte
//	result, err := client.UploadBytes(ctx, "photos", data)
//
//	// Download to io.Writer (streaming)
//	client.Download(ctx, "photos", fileID, outFile)
//
//	// Download to memory
//	data, err := client.DownloadBytes(ctx, "photos", fileID)
package sdk
