package main

import (
	"context"
	"errors"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
)

func (s *storageRPC) RenewLeases(ctx context.Context, req *pb.RenewLeasesRequest) (*pb.RenewLeasesResponse, error) {
	if len(req.GetRenewals()) > database.MaxPlacementBatch {
		return nil, invalidExecution()
	}
	reply, err := database.RenewLeases(ctx, s.reservePool(), req)
	if errors.Is(err, database.ErrPlacementFrame) {
		return nil, executionLimit()
	}
	if err != nil {
		return nil, placementError(ctx, "RenewLeases", err)
	}
	return reply, nil
}
