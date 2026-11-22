package grpc

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func MapStatus(err error) *core.Error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	notAStatusError := !ok || st.Code() == codes.OK
	if notAStatusError {
		return core.Wrap(core.SOURCE_UNAVAILABLE, err)
	}
	code := mapCode(st.Code())
	if code == core.OK {
		return nil
	}
	return core.Wrap(code, err)
}

func ClassifyError(err error) base.ErrorClass {
	if err == nil {
		return base.ErrorClassUnspecified
	}
	st, ok := status.FromError(err)
	if !ok {
		return base.ErrorClassConnection
	}
	return classifyCode(st.Code())
}

// Unknown codes map to INTERNAL_ERROR, never OK, so a new grpc-go code cannot surface as success.
func mapCode(c codes.Code) core.ErrorCode {
	switch c {
	case codes.OK:
		return core.OK
	case codes.Canceled, codes.DeadlineExceeded:
		return core.QUERY_TIMEOUT
	case codes.Unauthenticated, codes.PermissionDenied:
		return core.PERMISSION_DENIED
	case codes.InvalidArgument, codes.FailedPrecondition, codes.OutOfRange:
		return core.INVALID_QUERY
	case codes.NotFound, codes.Unimplemented:
		return core.FEATURE_DISABLED
	case codes.ResourceExhausted:
		return core.RATE_LIMITED
	case codes.Unavailable:
		return core.SOURCE_UNAVAILABLE
	case codes.AlreadyExists,
		codes.Aborted,
		codes.DataLoss,
		codes.Internal,
		codes.Unknown:
		return core.INTERNAL_ERROR
	default:
		return core.INTERNAL_ERROR
	}
}

func classifyCode(c codes.Code) base.ErrorClass {
	switch c {
	case codes.OK:
		return base.ErrorClassUnspecified
	case codes.Canceled, codes.DeadlineExceeded, codes.ResourceExhausted:
		return base.ErrorClassTransient
	case codes.Unauthenticated, codes.PermissionDenied:
		return base.ErrorClassPermission
	case codes.Unavailable:
		return base.ErrorClassConnection
	case codes.Aborted, codes.DataLoss, codes.Internal, codes.Unknown:
		return base.ErrorClassProtocol
	default:
		return base.ErrorClassUnspecified
	}
}
