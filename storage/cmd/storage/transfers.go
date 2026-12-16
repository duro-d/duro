package main

import (
	"context"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
)

func (s *storageRPC) BeginTransfer(ctx context.Context, req *pb.BeginTransferRequest) (*pb.BeginTransferResponse, error) {
	if req.GetObjectId() == "" || req.GetTransitionId() == "" || req.GetTargetWorkerId() == "" ||
		req.Source != nil && (!validOwner(req.Source) || req.Source.ObjectId != req.ObjectId) ||
		req.ReplacesTransitionId != nil && (req.Source == nil || req.GetReplacesTransitionId() == "") {
		return nil, invalidExecution()
	}
	move, err := database.BeginTransfer(ctx, s.reservePool(), req)
	if err != nil {
		return nil, placementError(ctx, "BeginTransfer", err)
	}
	return &pb.BeginTransferResponse{Transfer: move}, nil
}

func (s *storageRPC) FenceTransfer(ctx context.Context, req *pb.FenceTransferRequest) (*pb.FenceTransferResponse, error) {
	if !validOwner(req.GetSource()) || req.GetTransitionId() == "" ||
		req.GetDrainAcknowledged() == nil && req.GetRequireExpiredLease() == nil {
		return nil, invalidExecution()
	}
	move, err := database.FenceTransfer(ctx, s.reservePool(), req)
	if err != nil {
		return nil, placementError(ctx, "FenceTransfer", err)
	}
	return &pb.FenceTransferResponse{Transfer: move}, nil
}

func (s *storageRPC) FinishTransfer(ctx context.Context, req *pb.FinishTransferRequest) (*pb.FinishTransferResponse, error) {
	if !validOwner(req.GetActivatedOwner()) || req.GetTransitionId() == "" {
		return nil, invalidExecution()
	}
	if err := database.FinishTransfer(ctx, s.reservePool(), req); err != nil {
		return nil, placementError(ctx, "FinishTransfer", err)
	}
	return &pb.FinishTransferResponse{}, nil
}

func (s *storageRPC) CheckDrain(ctx context.Context, req *pb.CheckDrainRequest) (*pb.CheckDrainResponse, error) {
	if !validOwner(req.GetSource()) || req.GetTransitionId() == "" {
		return nil, invalidExecution()
	}
	move, err := database.CheckDrain(ctx, s.reservePool(), req)
	if err != nil {
		return nil, placementError(ctx, "CheckDrain", err)
	}
	return &pb.CheckDrainResponse{Transfer: move}, nil
}

func (s *storageRPC) GetOwner(ctx context.Context, req *pb.GetOwnerRequest) (*pb.GetOwnerResponse, error) {
	if req.GetObjectId() == "" {
		return nil, invalidExecution()
	}
	reply, err := database.GetOwner(ctx, s.reservePool(), req.ObjectId)
	if err != nil {
		return nil, placementError(ctx, "GetOwner", err)
	}
	return reply, nil
}
