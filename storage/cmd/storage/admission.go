package main

import (
	"context"
	"strings"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

type admission struct {
	ordinary chan struct{}
	reserved chan struct{}
	metrics  *storageMetrics
}

func newAdmission(metrics *storageMetrics) *admission {
	return &admission{ordinary: make(chan struct{}, 32), reserved: make(chan struct{}, 8), metrics: metrics}
}

func reservedRPC(method string) bool {
	switch method {
	case pb.ExecutionStateService_ResolveCommit_FullMethodName, pb.ExecutionStateService_CheckDrain_FullMethodName,
		pb.PlacementService_RegisterControllerTerm_FullMethodName, pb.PlacementService_GetOwner_FullMethodName,
		pb.PlacementService_AbandonCreate_FullMethodName, pb.PlacementService_BeginTransfer_FullMethodName,
		pb.PlacementService_FenceTransfer_FullMethodName, pb.PlacementService_FinishTransfer_FullMethodName,
		pb.PlacementService_RenewLeases_FullMethodName, pb.PlacementService_ListPlacements_FullMethodName:
		return true
	default:
		return false
	}
}

func (a *admission) intercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if !strings.HasPrefix(info.FullMethod, "/duro.v1.") {
		return handler(ctx, req)
	}
	slots, class := a.ordinary, "ordinary"
	if reservedRPC(info.FullMethod) {
		slots, class = a.reserved, "reserved"
	}
	select {
	case slots <- struct{}{}:
		a.metrics.admitted.WithLabelValues(class).Inc()
		defer func() {
			a.metrics.admitted.WithLabelValues(class).Dec()
			<-slots
		}()
		return handler(ctx, req)
	default:
		a.metrics.rejected.WithLabelValues(class).Inc()
		return nil, rpcError(codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_OVERLOADED)
	}
}
