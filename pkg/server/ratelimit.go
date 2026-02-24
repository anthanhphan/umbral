// Package server provides shared gRPC server lifecycle utilities.
// ratelimit.go implements request rate limiting and backpressure via gRPC interceptors.
package server

import (
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RateLimiter provides concurrency-based rate limiting for gRPC streams.
// Uses a semaphore pattern: rejects requests when at capacity rather than queuing.
type RateLimiter struct {
	maxConcurrent int32
	inflight      int32
}

// NewRateLimiter creates a rate limiter with the given max concurrent requests.
func NewRateLimiter(maxConcurrent int) *RateLimiter {
	if maxConcurrent <= 0 {
		maxConcurrent = 32
	}
	return &RateLimiter{maxConcurrent: int32(maxConcurrent)}
}

// StreamServerInterceptor returns a gRPC stream interceptor that limits
// concurrent stream RPCs (primarily uploads/downloads).
func (rl *RateLimiter) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(
		srv interface{},
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		current := atomic.AddInt32(&rl.inflight, 1)
		defer atomic.AddInt32(&rl.inflight, -1)

		if current > rl.maxConcurrent {
			return status.Errorf(codes.ResourceExhausted,
				"server at capacity: %d/%d concurrent streams", current, rl.maxConcurrent)
		}
		return handler(srv, ss)
	}
}
