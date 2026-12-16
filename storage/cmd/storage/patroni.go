package main

import (
	"context"
	"strings"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

func bindPrimary(manager *database.PrimaryManager) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !strings.HasPrefix(info.FullMethod, "/duro.v1.") {
			return handler(ctx, req)
		}
		// Expire database work before the caller's deadline, leaving time
		// to report that a synchronous commit could not be confirmed.
		budget := 3 * time.Second
		if deadline, ok := ctx.Deadline(); ok {
			budget = min(budget, time.Until(deadline)-100*time.Millisecond)
		}
		if budget <= 0 {
			return nil, rpcError(codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
		}
		work, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		bind := manager.Bind
		if reservedRPC(info.FullMethod) {
			bind = manager.BindReserved
		}
		bound, err := bind(work)
		if err != nil {
			return nil, rpcError(codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
		}
		return handler(bound, req)
	}
}
