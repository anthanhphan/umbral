// SDK guide: complete workflow from connect to cleanup.
//
//	docker compose up -d
//	go run ./example/sdk_guide/main.go
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/anthanhphan/umbral/sdk"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("error: %v", err)
	}
}

func run() error {
	addrs := []string{
		"localhost:9001", "localhost:9002", "localhost:9003",
		"localhost:9004", "localhost:9005", "localhost:9006",
	}

	// --- Connect ---
	fmt.Println("connecting to cluster...")
	client, err := sdk.NewClient(addrs,
		sdk.WithHealthCheckInterval(3*time.Second),
		sdk.WithPingTimeout(2*time.Second),
		sdk.WithMaxRetries(6),
	)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer client.Close()

	if err := waitHealthy(client, 30*time.Second); err != nil {
		return err
	}
	fmt.Printf("cluster ready: %d/%d nodes\n", client.HealthyNodes(), client.TotalNodes())

	ctx := context.Background()
	bucket := "sdk-guide"

	// --- Create bucket ---
	fmt.Printf("creating bucket %q ...\n", bucket)
	info, err := client.CreateBucket(ctx, bucket,
		sdk.WithReplicationFactor(3),
		sdk.WithMaxFileSize(100*1024*1024),
	)
	if err != nil {
		if errors.Is(err, sdk.ErrAlreadyExists) {
			info, err = client.GetBucket(ctx, bucket)
			if err != nil {
				return fmt.Errorf("get bucket: %w", err)
			}
		} else {
			return fmt.Errorf("create bucket: %w", err)
		}
	}
	fmt.Printf("bucket ready: RF=%d, schema_version=%d\n", info.ReplicationFactor, info.SchemaVersion)

	// --- Prepare test files ---
	_ = os.MkdirAll("uploads", 0o755)
	_ = os.MkdirAll("downloads", 0o755)
	defer os.RemoveAll("uploads")
	defer os.RemoveAll("downloads")

	testFiles := []struct {
		name string
		size int
	}{
		{"hello.txt", 36},
		{"random_1mb.bin", 1024 * 1024},
		{"large_10mb.bin", 10 * 1024 * 1024},
	}

	// write hello.txt as text, others as random/deterministic
	_ = os.WriteFile(filepath.Join("uploads", "hello.txt"), []byte("Hello, Umbral! This is a test file.\n"), 0o600)
	writeRandomFile(filepath.Join("uploads", "random_1mb.bin"), 1024*1024)
	writeDeterministicFile(filepath.Join("uploads", "large_10mb.bin"), 10*1024*1024)

	// --- Upload (streaming from disk) ---
	fmt.Println("uploading files...")
	fileIDs := make([]string, len(testFiles))
	for i, tf := range testFiles {
		f, _ := os.Open(filepath.Join("uploads", tf.name))
		result, err := client.Upload(ctx, bucket, f)
		_ = f.Close()
		if err != nil {
			return fmt.Errorf("upload %s: %w", tf.name, err)
		}
		fileIDs[i] = result.FileID
		fmt.Printf("  %s -> %s (%d bytes, %d chunks)\n", tf.name, result.FileID, result.TotalSizeBytes, result.NumChunks)
	}

	// --- Upload from memory ---
	memData := []byte("in-memory upload test data")
	memResult, err := client.UploadBytes(ctx, bucket, memData)
	if err != nil {
		return fmt.Errorf("upload bytes: %w", err)
	}
	fmt.Printf("  memory -> %s (%d bytes)\n", memResult.FileID, memResult.TotalSizeBytes)

	// --- Download to disk ---
	fmt.Println("downloading files...")
	for i, tf := range testFiles {
		out, _ := os.Create(filepath.Join("downloads", tf.name))
		err := client.Download(ctx, bucket, fileIDs[i], out)
		_ = out.Close()
		if err != nil {
			return fmt.Errorf("download %s: %w", tf.name, err)
		}
	}

	// --- Download to memory ---
	memDown, err := client.DownloadBytes(ctx, bucket, memResult.FileID)
	if err != nil {
		return fmt.Errorf("download bytes: %w", err)
	}
	if !bytes.Equal(memData, memDown) {
		return fmt.Errorf("memory data mismatch")
	}

	// --- Verify integrity ---
	fmt.Println("verifying integrity...")
	for _, tf := range testFiles {
		orig, _ := os.ReadFile(filepath.Join("uploads", tf.name))
		down, _ := os.ReadFile(filepath.Join("downloads", tf.name))
		if !bytes.Equal(orig, down) {
			return fmt.Errorf("%s: data mismatch", tf.name)
		}
		fmt.Printf("  %s: %d bytes OK\n", tf.name, len(orig))
	}
	fmt.Println("  memory: OK")

	// --- Error handling ---
	fmt.Println("error handling...")
	if _, err := client.GetBucket(ctx, "nonexistent"); err != nil {
		fmt.Printf("  GetBucket(nonexistent): %v\n", err)
	}
	if _, err := client.DownloadBytes(ctx, bucket, "bad-id"); err != nil {
		fmt.Printf("  Download(bad-id): %v\n", err)
	}

	// --- Cleanup ---
	_ = client.DropBucket(ctx, bucket)
	fmt.Println("done")
	return nil
}

// helpers

func waitHealthy(c *sdk.Client, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for c.HealthyNodes() == 0 {
		if time.Now().After(deadline) {
			return fmt.Errorf("no healthy nodes after %s", timeout)
		}
		time.Sleep(500 * time.Millisecond)
	}
	return nil
}

func writeRandomFile(path string, size int) {
	f, _ := os.Create(path)
	defer f.Close()
	_, _ = io.CopyN(f, rand.Reader, int64(size))
}

func writeDeterministicFile(path string, size int) {
	f, _ := os.Create(path)
	defer f.Close()
	chunk := make([]byte, 1024*1024)
	for i := range chunk {
		chunk[i] = byte(i % 251)
	}
	for written := 0; written < size; {
		n := len(chunk)
		if size-written < n {
			n = size - written
		}
		w, _ := f.Write(chunk[:n])
		written += w
	}
}
