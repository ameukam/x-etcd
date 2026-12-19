// Package rpctypes defines wire-compatible etcd v3 gRPC status errors.
package rpctypes

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// EtcdError wraps a gRPC status code and description matching etcd v3 semantics.
type EtcdError struct {
	code codes.Code
	desc string
}

func (e EtcdError) Code() codes.Code { return e.code }
func (e EtcdError) Error() string    { return e.desc }

// GRPCStatus allows returning EtcdError directly from gRPC server handlers.
func (e EtcdError) GRPCStatus() *status.Status {
	return status.New(e.code, e.desc)
}

// Server-side gRPC status errors (exact upstream etcd v3 wire messages).
var (
	ErrGRPCEmptyKey               = status.Error(codes.InvalidArgument, "etcdserver: key is not provided")
	ErrGRPCKeyNotFound            = status.Error(codes.InvalidArgument, "etcdserver: key not found")
	ErrGRPCValueProvided          = status.Error(codes.InvalidArgument, "etcdserver: value is provided")
	ErrGRPCLeaseProvided          = status.Error(codes.InvalidArgument, "etcdserver: lease is provided")
	ErrGRPCTooManyOps             = status.Error(codes.InvalidArgument, "etcdserver: too many operations in txn request")
	ErrGRPCDuplicateKey           = status.Error(codes.InvalidArgument, "etcdserver: duplicate key given in txn request")
	ErrGRPCInvalidSortOption      = status.Error(codes.InvalidArgument, "etcdserver: invalid sort option")
	ErrGRPCCompacted              = status.Error(codes.OutOfRange, "etcdserver: mvcc: required revision has been compacted")
	ErrGRPCFutureRev              = status.Error(codes.OutOfRange, "etcdserver: mvcc: required revision is a future revision")
	ErrGRPCNoSpace                = status.Error(codes.ResourceExhausted, "etcdserver: mvcc: database space exceeded")
	ErrGRPCLeaseNotFound          = status.Error(codes.NotFound, "etcdserver: requested lease not found")
	ErrGRPCLeaseExist             = status.Error(codes.FailedPrecondition, "etcdserver: lease already exists")
	ErrGRPCLeaseTTLTooLarge       = status.Error(codes.OutOfRange, "etcdserver: too large lease TTL")
	ErrGRPCWatchCanceled          = status.Error(codes.Canceled, "etcdserver: watch canceled")
	ErrGRPCMemberExist            = status.Error(codes.FailedPrecondition, "etcdserver: member ID already exist")
	ErrGRPCPeerURLExist           = status.Error(codes.FailedPrecondition, "etcdserver: Peer URLs already exists")
	ErrGRPCMemberNotFound         = status.Error(codes.NotFound, "etcdserver: member not found")
	ErrGRPCMemberNotLearner       = status.Error(codes.FailedPrecondition, "etcdserver: can only promote a learner member")
	ErrGRPCRootUserNotExist       = status.Error(codes.FailedPrecondition, "etcdserver: root user does not exist")
	ErrGRPCRootRoleNotExist       = status.Error(codes.FailedPrecondition, "etcdserver: root user does not have root role")
	ErrGRPCUserAlreadyExist       = status.Error(codes.FailedPrecondition, "etcdserver: user name already exists")
	ErrGRPCUserEmpty              = status.Error(codes.InvalidArgument, "etcdserver: user name is empty")
	ErrGRPCUserNotFound           = status.Error(codes.FailedPrecondition, "etcdserver: user name not found")
	ErrGRPCRoleAlreadyExist       = status.Error(codes.FailedPrecondition, "etcdserver: role name already exists")
	ErrGRPCRoleNotFound           = status.Error(codes.FailedPrecondition, "etcdserver: role name not found")
	ErrGRPCRoleEmpty              = status.Error(codes.InvalidArgument, "etcdserver: role name is empty")
	ErrGRPCAuthFailed             = status.Error(codes.InvalidArgument, "etcdserver: authentication failed, invalid user ID or password")
	ErrGRPCPermissionNotGiven     = status.Error(codes.InvalidArgument, "etcdserver: permission not given")
	ErrGRPCPermissionDenied       = status.Error(codes.PermissionDenied, "etcdserver: permission denied")
	ErrGRPCRoleNotGranted         = status.Error(codes.FailedPrecondition, "etcdserver: role is not granted to the user")
	ErrGRPCPermissionNotGranted   = status.Error(codes.FailedPrecondition, "etcdserver: permission is not granted to the role")
	ErrGRPCAuthNotEnabled         = status.Error(codes.FailedPrecondition, "etcdserver: authentication is not enabled")
	ErrGRPCInvalidAuthToken       = status.Error(codes.Unauthenticated, "etcdserver: invalid auth token")
	ErrGRPCNoLeader               = status.Error(codes.Unavailable, "etcdserver: no leader")
	ErrGRPCNotLeader              = status.Error(codes.FailedPrecondition, "etcdserver: not leader")
	ErrGRPCLeaderChanged          = status.Error(codes.Unavailable, "etcdserver: leader changed")
	ErrGRPCStopped                = status.Error(codes.Unavailable, "etcdserver: server stopped")
	ErrGRPCTimeout                = status.Error(codes.Unavailable, "etcdserver: request timed out")
	ErrGRPCBadLeaderTransferee    = status.Error(codes.FailedPrecondition, "etcdserver: bad leader transferee")
	ErrGRPCRequestTooLarge        = status.Error(codes.InvalidArgument, "etcdserver: request is too large")
	ErrGRPCRequestTooManyRequests = status.Error(codes.ResourceExhausted, "etcdserver: too many requests")
)

func toEtcdErr(err error) error {
	s, _ := status.FromError(err)
	return EtcdError{code: s.Code(), desc: s.Message()}
}

// Client-side canonical errors (matching errors.Is / == checks).
var (
	ErrEmptyKey               = toEtcdErr(ErrGRPCEmptyKey)
	ErrKeyNotFound            = toEtcdErr(ErrGRPCKeyNotFound)
	ErrValueProvided          = toEtcdErr(ErrGRPCValueProvided)
	ErrLeaseProvided          = toEtcdErr(ErrGRPCLeaseProvided)
	ErrTooManyOps             = toEtcdErr(ErrGRPCTooManyOps)
	ErrDuplicateKey           = toEtcdErr(ErrGRPCDuplicateKey)
	ErrInvalidSortOption      = toEtcdErr(ErrGRPCInvalidSortOption)
	ErrCompacted              = toEtcdErr(ErrGRPCCompacted)
	ErrFutureRev              = toEtcdErr(ErrGRPCFutureRev)
	ErrNoSpace                = toEtcdErr(ErrGRPCNoSpace)
	ErrLeaseNotFound          = toEtcdErr(ErrGRPCLeaseNotFound)
	ErrLeaseExist             = toEtcdErr(ErrGRPCLeaseExist)
	ErrLeaseTTLTooLarge       = toEtcdErr(ErrGRPCLeaseTTLTooLarge)
	ErrWatchCanceled          = toEtcdErr(ErrGRPCWatchCanceled)
	ErrMemberExist            = toEtcdErr(ErrGRPCMemberExist)
	ErrPeerURLExist           = toEtcdErr(ErrGRPCPeerURLExist)
	ErrMemberNotFound         = toEtcdErr(ErrGRPCMemberNotFound)
	ErrMemberNotLearner       = toEtcdErr(ErrGRPCMemberNotLearner)
	ErrRootUserNotExist       = toEtcdErr(ErrGRPCRootUserNotExist)
	ErrRootRoleNotExist       = toEtcdErr(ErrGRPCRootRoleNotExist)
	ErrUserAlreadyExist       = toEtcdErr(ErrGRPCUserAlreadyExist)
	ErrUserEmpty              = toEtcdErr(ErrGRPCUserEmpty)
	ErrUserNotFound           = toEtcdErr(ErrGRPCUserNotFound)
	ErrRoleAlreadyExist       = toEtcdErr(ErrGRPCRoleAlreadyExist)
	ErrRoleNotFound           = toEtcdErr(ErrGRPCRoleNotFound)
	ErrRoleEmpty              = toEtcdErr(ErrGRPCRoleEmpty)
	ErrAuthFailed             = toEtcdErr(ErrGRPCAuthFailed)
	ErrPermissionNotGiven     = toEtcdErr(ErrGRPCPermissionNotGiven)
	ErrPermissionDenied       = toEtcdErr(ErrGRPCPermissionDenied)
	ErrRoleNotGranted         = toEtcdErr(ErrGRPCRoleNotGranted)
	ErrPermissionNotGranted   = toEtcdErr(ErrGRPCPermissionNotGranted)
	ErrAuthNotEnabled         = toEtcdErr(ErrGRPCAuthNotEnabled)
	ErrInvalidAuthToken       = toEtcdErr(ErrGRPCInvalidAuthToken)
	ErrNoLeader               = toEtcdErr(ErrGRPCNoLeader)
	ErrNotLeader              = toEtcdErr(ErrGRPCNotLeader)
	ErrLeaderChanged          = toEtcdErr(ErrGRPCLeaderChanged)
	ErrStopped                = toEtcdErr(ErrGRPCStopped)
	ErrTimeout                = toEtcdErr(ErrGRPCTimeout)
	ErrBadLeaderTransferee    = toEtcdErr(ErrGRPCBadLeaderTransferee)
	ErrRequestTooLarge        = toEtcdErr(ErrGRPCRequestTooLarge)
	ErrRequestTooManyRequests = toEtcdErr(ErrGRPCRequestTooManyRequests)

	descToErr = map[string]error{}
)

func init() {
	for _, e := range []error{
		ErrEmptyKey, ErrKeyNotFound, ErrValueProvided, ErrLeaseProvided,
		ErrTooManyOps, ErrDuplicateKey, ErrInvalidSortOption, ErrCompacted,
		ErrFutureRev, ErrNoSpace, ErrLeaseNotFound, ErrLeaseExist,
		ErrLeaseTTLTooLarge, ErrWatchCanceled, ErrMemberExist, ErrPeerURLExist, ErrMemberNotFound,
		ErrMemberNotLearner, ErrRootUserNotExist, ErrRootRoleNotExist,
		ErrUserAlreadyExist, ErrUserEmpty, ErrUserNotFound, ErrRoleAlreadyExist,
		ErrRoleNotFound, ErrRoleEmpty, ErrAuthFailed, ErrPermissionNotGiven,
		ErrPermissionDenied, ErrRoleNotGranted, ErrPermissionNotGranted,
		ErrAuthNotEnabled, ErrInvalidAuthToken, ErrNoLeader, ErrNotLeader,
		ErrLeaderChanged, ErrStopped, ErrTimeout, ErrBadLeaderTransferee,
		ErrRequestTooLarge, ErrRequestTooManyRequests,
	} {
		descToErr[e.Error()] = e
	}
}

// Error converts a gRPC status error into the canonical EtcdError if known.
func Error(err error) error {
	if err == nil {
		return nil
	}
	var etcdErr EtcdError
	if errors.As(err, &etcdErr) {
		return err
	}
	ev, ok := status.FromError(err)
	if !ok {
		return err
	}
	if mapped, found := descToErr[ev.Message()]; found {
		return mapped
	}
	return err
}
