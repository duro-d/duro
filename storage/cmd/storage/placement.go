package main

import (
	"context"
	"errors"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"

	"github.com/duro-d/duro/storage/internal/database"
	"google.golang.org/grpc/codes"
)

const maxOperationBytes = 64 << 10

func (s *storageRPC) RegisterControllerTerm(ctx context.Context, req *pb.RegisterControllerTermRequest) (*pb.RegisterControllerTermResponse, error) {
	if err := database.RegisterControllerTerm(ctx, s.reservePool(), req.GetControllerTerm()); err != nil {
		return nil, placementError(ctx, "RegisterControllerTerm", err)
	}
	return &pb.RegisterControllerTermResponse{}, nil
}

func (s *storageRPC) ReserveCreate(ctx context.Context, req *pb.ReserveCreateRequest) (*pb.ReserveCreateResponse, error) {
	if err := validateCreateOperation(req.GetOperation()); err != nil {
		return nil, err
	}
	if req.GetTargetWorkerId() == "" || len(req.GetReservationToken()) == 0 {
		return nil, invalidExecution()
	}
	response, err := database.ReserveCreate(ctx, s.db, req)
	if err != nil {
		return nil, placementError(ctx, "ReserveCreate", err)
	}
	return response, nil
}

func (s *storageRPC) AbandonCreate(ctx context.Context, req *pb.AbandonCreateRequest) (*pb.AbandonCreateResponse, error) {
	owner := req.GetOwner()
	if owner.GetObjectId() == "" || owner.GetWorkerId() == "" || owner.GetEpoch() == 0 ||
		req.GetRequestId() == "" || len(req.GetReservationToken()) == 0 {
		return nil, rpcError(codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	}
	if err := database.AbandonCreate(ctx, s.reservePool(), req); err != nil {
		return nil, placementError(ctx, "AbandonCreate", err)
	}
	return &pb.AbandonCreateResponse{}, nil
}

func placementError(ctx context.Context, method string, err error) error {
	switch {
	case ctx.Err() != nil:
		return databaseError(ctx, method, err)
	case errors.Is(err, database.ErrStaleController):
		return rpcError(codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_CONTROLLER)
	case errors.Is(err, database.ErrStaleOwner):
		return rpcError(codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	case errors.Is(err, database.ErrRequestConflict):
		return rpcError(codes.AlreadyExists, pb.ErrorCode_ERROR_CODE_REQUEST_ID_CONFLICT)
	case errors.Is(err, database.ErrObjectExists):
		return rpcError(codes.AlreadyExists, pb.ErrorCode_ERROR_CODE_OBJECT_ALREADY_EXISTS)
	case errors.Is(err, database.ErrObjectNotFound):
		return rpcError(codes.NotFound, pb.ErrorCode_ERROR_CODE_NOT_FOUND)
	case errors.Is(err, database.ErrKVLimit):
		return executionLimit()
	case errors.Is(err, database.ErrPlacementUnavailable), errors.Is(err, database.ErrCreatePending), errors.Is(err, database.ErrEpochExhausted), errors.Is(err, database.ErrRevisionExhausted):
		return rpcError(codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
	default:
		return databaseError(ctx, method, err)
	}
}
