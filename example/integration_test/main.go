// Full integration test: SDK API, data integrity, fault tolerance, stress.
//
//	docker compose up -d
//	go run ./example/integration_test/main.go
//	go run ./example/integration_test/main.go -groups "fault,stress"
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anthanhphan/umbral/sdk"
)

// test framework

var (
	results []result
	mu      sync.Mutex
)

type result struct {
	group, name string
	passed      bool
	elapsed     time.Duration
	err         error
}

func test(group, name string, fn func() error) {
	fmt.Printf("  [%s] %s ... ", group, name)
	start := time.Now()
	err := fn()
	d := time.Since(start)
	r := result{group: group, name: name, elapsed: d}
	if err != nil {
		r.err = err
		fmt.Printf("FAIL (%s)\n    %v\n", d, err)
	} else {
		r.passed = true
		fmt.Printf("PASS (%s)\n", d)
	}
	mu.Lock()
	results = append(results, r)
	mu.Unlock()
}

// docker helpers

func pause(node string)   { _ = exec.Command("docker", "pause", node).Run() }
func unpause(node string) { _ = exec.Command("docker", "unpause", node).Run() }
func unpauseAll() {
	for i := 1; i <= 6; i++ {
		unpause(fmt.Sprintf("umbral-node-%d", i))
	}
}

func main() {
	if err := run(); err != nil {
		log.Fatalf("error: %v", err)
	}
}

func run() error {
	groupsFlag := flag.String("groups", "sdk,integrity,fault,stress", "test groups to run")
	flag.Parse()

	groups := map[string]bool{}
	for _, g := range strings.Split(*groupsFlag, ",") {
		groups[strings.TrimSpace(g)] = true
	}

	addrs := []string{
		"localhost:9001", "localhost:9002", "localhost:9003",
		"localhost:9004", "localhost:9005", "localhost:9006",
	}
	client, err := sdk.NewClient(addrs,
		sdk.WithHealthCheckInterval(2*time.Second),
		sdk.WithPingTimeout(2*time.Second),
		sdk.WithMaxRetries(6),
	)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer client.Close()
	defer unpauseAll()

	fmt.Println("waiting for cluster...")
	deadline := time.Now().Add(60 * time.Second)
	for client.HealthyNodes() < client.TotalNodes() {
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout: %d/%d healthy", client.HealthyNodes(), client.TotalNodes())
		}
		time.Sleep(time.Second)
	}
	fmt.Printf("ready: %d nodes\n", client.TotalNodes())

	ctx := context.Background()

	// ── SDK API ──

	if groups["sdk"] {
		fmt.Println("\n-- SDK API --")
		b := "test-sdk"

		test("SDK", "CreateBucket", func() error {
			_, err := client.CreateBucket(ctx, b, sdk.WithReplicationFactor(3), sdk.WithMaxFileSize(50*1024*1024))
			return err
		})

		test("SDK", "GetBucket", func() error {
			info, err := client.GetBucket(ctx, b)
			if err != nil {
				return err
			}
			if info.ReplicationFactor != 3 {
				return fmt.Errorf("RF=%d, want 3", info.ReplicationFactor)
			}
			return nil
		})

		test("SDK", "GetBucket non-existent", func() error {
			_, err := client.GetBucket(ctx, "nonexistent")
			if err == nil {
				return fmt.Errorf("expected error")
			}
			return nil
		})

		test("SDK", "UploadBytes + DownloadBytes", func() error {
			data := []byte("roundtrip test")
			res, err := client.UploadBytes(ctx, b, data)
			if err != nil {
				return err
			}
			got, err := client.DownloadBytes(ctx, b, res.FileID)
			if err != nil {
				return err
			}
			if !bytes.Equal(data, got) {
				return fmt.Errorf("mismatch")
			}
			return nil
		})

		test("SDK", "Download non-existent file", func() error {
			_, err := client.DownloadBytes(ctx, b, "bad-id")
			if err == nil {
				return fmt.Errorf("expected error")
			}
			return nil
		})

		test("SDK", "CreateBucket duplicate", func() error {
			_, err := client.CreateBucket(ctx, b, sdk.WithReplicationFactor(3))
			if err == nil {
				return nil // some FSMs allow idempotent create
			}
			if !errors.Is(err, sdk.ErrAlreadyExists) {
				return fmt.Errorf("got %v, want ErrAlreadyExists", err)
			}
			return nil
		})

		_ = client.DropBucket(ctx, b)
		time.Sleep(5 * time.Second)
	}

	// ── Data Integrity ──

	if groups["integrity"] {
		fmt.Println("\n-- Data Integrity --")
		b := "test-integrity"
		createBucket(client, b)

		sizes := []struct {
			name string
			size int
		}{
			{"1 byte", 1},
			{"1 KB", 1024},
			{"256 KB", 256 * 1024},
			{"1 MB", 1024 * 1024},
			{"5 MB", 5 * 1024 * 1024},
			{"10 MB", 10 * 1024 * 1024},
		}
		for _, s := range sizes {
			s := s
			test("INTEG", s.name, func() error {
				return roundtrip(client, b, makeData(s.size))
			})
		}

		test("INTEG", "10 sequential files", func() error {
			for i := 0; i < 10; i++ {
				d := makeData(64 * 1024)
				d[0] = byte(i)
				if err := roundtrip(client, b, d); err != nil {
					return fmt.Errorf("file %d: %w", i, err)
				}
			}
			return nil
		})

		test("INTEG", "duplicate data, different IDs", func() error {
			data := makeData(1024)
			r1, _ := client.UploadBytes(ctx, b, data)
			r2, _ := client.UploadBytes(ctx, b, data)
			if r1.FileID == r2.FileID {
				return fmt.Errorf("same ID")
			}
			return nil
		})

		_ = client.DropBucket(ctx, b)
		time.Sleep(5 * time.Second)
	}

	// ── Fault Tolerance ──

	if groups["fault"] {
		fmt.Println("\n-- Fault Tolerance --")
		b := "test-fault"
		createBucket(client, b)
		data := makeData(2 * 1024 * 1024)

		test("FAULT", "happy path", func() error {
			return roundtrip(client, b, data)
		})

		test("FAULT", "1 data-only down", func() error {
			pause("umbral-node-4")
			defer func() { unpauseAll(); time.Sleep(5 * time.Second) }()
			time.Sleep(2 * time.Second)
			return roundtrip(client, b, data)
		})

		test("FAULT", "1 raft follower down", func() error {
			pause("umbral-node-3")
			defer func() { unpauseAll(); time.Sleep(5 * time.Second) }()
			time.Sleep(3 * time.Second)
			return roundtrip(client, b, data)
		})

		test("FAULT", "leader down, re-election", func() error {
			pause("umbral-node-1")
			defer func() { unpauseAll(); time.Sleep(5 * time.Second) }()
			time.Sleep(5 * time.Second)
			return roundtrip(client, b, data)
		})

		test("FAULT", "2 data-only down", func() error {
			pause("umbral-node-4")
			pause("umbral-node-5")
			defer func() { unpauseAll(); time.Sleep(5 * time.Second) }()
			time.Sleep(2 * time.Second)
			return roundtrip(client, b, data)
		})

		test("FAULT", "1 raft + 1 data-only down", func() error {
			pause("umbral-node-2")
			pause("umbral-node-6")
			defer func() { unpauseAll(); time.Sleep(5 * time.Second) }()
			time.Sleep(3 * time.Second)
			return roundtrip(client, b, data)
		})

		test("FAULT", "upload then pause then download", func() error {
			res, err := client.UploadBytes(ctx, b, data)
			if err != nil {
				return err
			}
			pause("umbral-node-5")
			defer func() { unpauseAll(); time.Sleep(5 * time.Second) }()
			time.Sleep(2 * time.Second)
			got, err := client.DownloadBytes(ctx, b, res.FileID)
			if err != nil {
				return err
			}
			if !bytes.Equal(data, got) {
				return fmt.Errorf("mismatch")
			}
			return nil
		})

		test("FAULT", "all data-only down", func() error {
			pause("umbral-node-4")
			pause("umbral-node-5")
			pause("umbral-node-6")
			defer func() { unpauseAll(); time.Sleep(5 * time.Second) }()
			time.Sleep(2 * time.Second)
			return roundtrip(client, b, data)
		})

		test("FAULT", "no quorum (2 voters down)", func() error {
			pause("umbral-node-1")
			pause("umbral-node-2")
			defer func() { unpauseAll(); time.Sleep(5 * time.Second) }()
			time.Sleep(5 * time.Second)
			_, err := client.CreateBucket(ctx, "quorum-test", sdk.WithReplicationFactor(2))
			if err == nil {
				_ = client.DropBucket(ctx, "quorum-test")
				return fmt.Errorf("expected quorum failure")
			}
			return nil
		})

		test("FAULT", "full recovery", func() error {
			return roundtrip(client, b, data)
		})

		_ = client.DropBucket(ctx, b)
		time.Sleep(5 * time.Second)
	}

	// ── Stress ──

	if groups["stress"] {
		fmt.Println("\n-- Stress --")
		b := "test-stress"
		createBucket(client, b)

		test("STRESS", "20 sequential uploads", func() error {
			for i := 0; i < 20; i++ {
				d := makeData(128 * 1024)
				d[0] = byte(i)
				if err := roundtrip(client, b, d); err != nil {
					return fmt.Errorf("file %d: %w", i, err)
				}
			}
			return nil
		})

		test("STRESS", "5 concurrent uploads", func() error {
			var wg sync.WaitGroup
			var fails atomic.Int32
			for i := 0; i < 5; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					d := makeData(512 * 1024)
					d[0] = byte(idx)
					if err := roundtrip(client, b, d); err != nil {
						fails.Add(1)
					}
				}(i)
			}
			wg.Wait()
			if n := fails.Load(); n > 0 {
				return fmt.Errorf("%d failed", n)
			}
			return nil
		})

		test("STRESS", "20 MB file", func() error {
			return roundtrip(client, b, makeData(20*1024*1024))
		})

		test("STRESS", "upload during fault", func() error {
			d1, d2 := makeData(1024*1024), makeData(1024*1024)
			d2[0] = 0xFF
			r1, err := client.UploadBytes(ctx, b, d1)
			if err != nil {
				return err
			}
			pause("umbral-node-4")
			time.Sleep(2 * time.Second)
			r2, err := client.UploadBytes(ctx, b, d2)
			unpauseAll()
			if err != nil {
				return err
			}
			time.Sleep(5 * time.Second)
			g1, _ := client.DownloadBytes(ctx, b, r1.FileID)
			g2, _ := client.DownloadBytes(ctx, b, r2.FileID)
			if !bytes.Equal(d1, g1) || !bytes.Equal(d2, g2) {
				return fmt.Errorf("mismatch")
			}
			return nil
		})

		_ = client.DropBucket(ctx, b)
	}

	printSummary()
	return nil
}

// helpers

func makeData(size int) []byte {
	d := make([]byte, size)
	for i := range d {
		d[i] = byte(i % 256)
	}
	return d
}

func roundtrip(c *sdk.Client, bucket string, data []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	res, err := c.UploadBytes(ctx, bucket, data)
	if err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	got, err := c.DownloadBytes(ctx, bucket, res.FileID)
	if err != nil {
		return fmt.Errorf("download: %w", err)
	}
	if !bytes.Equal(data, got) {
		return fmt.Errorf("data mismatch (%d vs %d bytes)", len(data), len(got))
	}
	return nil
}

func createBucket(c *sdk.Client, name string) {
	ctx := context.Background()
	_, err := c.CreateBucket(ctx, name, sdk.WithReplicationFactor(3))
	if err != nil {
		_, _ = c.GetBucket(ctx, name) // may already exist
	}
}

func printSummary() {
	fmt.Println("\n-- Results --")
	groups := map[string][2]int{}
	order := []string{}
	total, failed := 0, 0

	for _, r := range results {
		if _, ok := groups[r.group]; !ok {
			order = append(order, r.group)
		}
		s := groups[r.group]
		s[1]++
		if r.passed {
			s[0]++
		} else {
			failed++
		}
		total++
		groups[r.group] = s
	}

	for _, g := range order {
		s := groups[g]
		status := "PASS"
		if s[0] < s[1] {
			status = "FAIL"
		}
		fmt.Printf("  %s %s: %d/%d\n", status, g, s[0], s[1])
	}

	fmt.Println("---")
	if failed > 0 {
		fmt.Printf("  TOTAL: %d/%d (%d failed)\n", total-failed, total, failed)
		for _, r := range results {
			if !r.passed {
				fmt.Printf("    [%s] %s: %v\n", r.group, r.name, r.err)
			}
		}
	} else {
		fmt.Printf("  ALL %d TESTS PASSED\n", total)
	}
}
