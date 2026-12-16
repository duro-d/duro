package main

import (
	"context"
	"errors"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
)

func (s *storageRPC) ListPlacements(ctx context.Context, req *pb.ListPlacementsRequest) (*pb.ListPlacementsResponse, error) {
	reply, err := database.ListPlacements(ctx, s.reservePool(), req)
	switch {
	case errors.Is(err, database.ErrPlacementCursor):
		return nil, invalidExecution()
	case errors.Is(err, database.ErrPlacementFrame):
		return nil, executionLimit()
	case err != nil:
		return nil, placementError(ctx, "ListPlacements", err)
	default:
		return reply, nil
	}
}
