package sdk

import (
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Sentinel errors returned by SDK operations.
var (
	ErrNotFound          = fmt.Errorf("umbral: not found")
	ErrBucketNotFound    = fmt.Errorf("umbral: bucket not found")
	ErrFileNotCommitted  = fmt.Errorf("umbral: file not committed")
	ErrSizeLimitExceeded = fmt.Errorf("umbral: file size limit exceeded")
	ErrAlreadyExists     = fmt.Errorf("umbral: already exists")
	ErrUnavailable       = fmt.Errorf("umbral: service unavailable")
)

// mapGRPCError converts gRPC status errors to SDK sentinel errors.
func mapGRPCError(err error) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return err
	}

	switch st.Code() {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", ErrNotFound, st.Message())
	case codes.AlreadyExists:
		return fmt.Errorf("%w: %s", ErrAlreadyExists, st.Message())
	case codes.ResourceExhausted:
		return fmt.Errorf("%w: %s", ErrSizeLimitExceeded, st.Message())
	case codes.FailedPrecondition:
		return fmt.Errorf("%w: %s", ErrFileNotCommitted, st.Message())
	case codes.Unavailable:
		return fmt.Errorf("%w: %s", ErrUnavailable, st.Message())
	default:
		return err
	}
}
