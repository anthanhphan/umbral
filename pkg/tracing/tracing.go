// Package tracing provides distributed trace context propagation for gRPC.
// It generates and propagates trace IDs through gRPC metadata, enabling
// cross-node request correlation for debugging distributed operations.
package tracing

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const traceIDKey = "x-trace-id"

// NewTraceID generates a new unique trace identifier.
func NewTraceID() string {
	return uuid.New().String()
}

// FromContext extracts the trace ID from gRPC incoming context metadata.
// Returns empty string if not present.
func FromContext(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	values := md.Get(traceIDKey)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

// ToContext adds a trace ID to outgoing gRPC context metadata.
func ToContext(ctx context.Context, traceID string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, traceIDKey, traceID)
}

// EnsureTraceID returns the trace ID from context, or generates a new one.
func EnsureTraceID(ctx context.Context) (context.Context, string) {
	traceID := FromContext(ctx)
	if traceID == "" {
		traceID = NewTraceID()
	}
	return ToContext(ctx, traceID), traceID
}

// UnaryServerInterceptor injects trace IDs into incoming requests that don't have one.
func UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		ctx, _ = EnsureTraceID(ctx)
		return handler(ctx, req)
	}
}

// StreamServerInterceptor injects trace IDs into incoming stream requests.
func StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(
		srv interface{},
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		ctx, _ := EnsureTraceID(ss.Context())
		wrapped := &tracedServerStream{ServerStream: ss, ctx: ctx}
		return handler(srv, wrapped)
	}
}

// tracedServerStream wraps a grpc.ServerStream with a context containing trace ID.
type tracedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *tracedServerStream) Context() context.Context {
	return s.ctx
}
