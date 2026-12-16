package main

import (
	"context"
	"errors"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"google.golang.org/grpc/codes"
)

func (s *storageRPC) RegisterControllerTerm(ctx context.Context, req *pb.RegisterControllerTermRequest) (*pb.RegisterControllerTermResponse, error) {
	if err := database.RegisterControllerTerm(ctx, s.db, req.GetControllerTerm()); err != nil {
		return nil, placementError(ctx, "RegisterControllerTerm", err)
	}
	return &pb.RegisterControllerTermResponse{}, nil
}

func placementError(ctx context.Context, method string, err error) error {
	switch {
	case ctx.Err() != nil:
		return packageError(ctx, method, err)
	case errors.Is(err, database.ErrStaleController):
		return rpcError(codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_CONTROLLER)
	default:
		return packageError(ctx, method, err)
	}
}
