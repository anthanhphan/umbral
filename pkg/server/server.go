// Package server provides shared gRPC server lifecycle utilities
// used by both the Control Plane and Data Plane applications.
package server

import (
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/anthanhphan/gosdk/logger"
	"google.golang.org/grpc"
)

const gracefulShutdownTimeout = 10 * time.Second

// Serve starts a gRPC server and blocks until a shutdown signal is received.
// onShutdown hooks are called before the gRPC server starts draining.
func Serve(server *grpc.Server, addr string, onShutdown ...func()) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.Serve(lis)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Infow("received signal, starting graceful shutdown", "signal", sig.String())

		// Run shutdown hooks (e.g., hint flush) before draining
		for _, fn := range onShutdown {
			fn()
		}

		// GracefulStop with deadline fallback to prevent infinite hangs
		done := make(chan struct{})
		go func() {
			server.GracefulStop()
			close(done)
		}()

		select {
		case <-done:
			logger.Info("graceful shutdown complete")
		case <-time.After(gracefulShutdownTimeout):
			logger.Warnw("graceful shutdown timed out, forcing stop",
				"timeout", gracefulShutdownTimeout)
			server.Stop()
		}
		return nil
	case err := <-errCh:
		return err
	}
}
