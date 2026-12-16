package main

import (
	"context"
	"errors"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"google.golang.org/grpc/codes"
)

func (s *storageRPC) ResolveCommit(ctx context.Context, req *pb.ResolveCommitRequest) (*pb.ResolveCommitResponse, error) {
	if !validOwner(req.GetOwner()) || req.GetExpectedRevision() == 0 {
		return nil, invalidExecution()
	}
	if err := validateOperation(req.Operation); err != nil {
		return nil, err
	}
	objectID := req.Operation.GetCreate().GetObjectId()
	if objectID == "" {
		objectID = req.Operation.GetInvoke().GetObjectId()
	}
	if objectID != req.Owner.ObjectId {
		return nil, invalidExecution()
	}

	reply, err := database.ResolveCommit(ctx, s.reservePool(), req)
	if errors.Is(err, database.ErrCommitUnresolved) {
		return nil, rpcError(codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
	}
	if err != nil {
		return nil, placementError(ctx, "ResolveCommit", err)
	}
	return reply, nil
}
