package main

import (
	"context"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/api/jsonvalue"
	"github.com/duro-d/duro/storage/internal/database"
	"google.golang.org/grpc/codes"
)

func (s *storageRPC) CommitExecution(ctx context.Context, req *pb.CommitExecutionRequest) (*pb.CommitExecutionResponse, error) {
	if !validOwner(req.GetOwner()) || !validCodeRef(req.GetCode()) || req.GetExpectedRevision() == 0 {
		return nil, invalidExecution()
	}
	if err := validateWorkerOperation(req.Owner, req.Operation, req.ReservationToken); err != nil {
		return nil, err
	}
	if err := validateCommitChanges(req.Outcome, req.Changes); err != nil {
		return nil, err
	}
	reply, err := database.CommitExecution(ctx, s.db, req)
	if err != nil {
		return nil, placementError(ctx, "CommitExecution", err)
	}
	return reply, nil
}

func (s *storageRPC) LoadExecution(ctx context.Context, req *pb.LoadExecutionRequest) (*pb.LoadExecutionResponse, error) {
	if !validOwner(req.GetOwner()) {
		return nil, invalidExecution()
	}
	if req.Operation != nil {
		if err := validateWorkerOperation(req.Owner, req.Operation, req.ReservationToken); err != nil {
			return nil, err
		}
	} else if len(req.ReservationToken) != 0 {
		return nil, invalidExecution()
	}
	reply, err := database.LoadExecution(ctx, s.db, req)
	if err != nil {
		return nil, placementError(ctx, "LoadExecution", err)
	}
	return reply, nil
}

func (s *storageRPC) LookupOperation(ctx context.Context, req *pb.LookupOperationRequest) (*pb.LookupOperationResponse, error) {
	if err := validateOperation(req); err != nil {
		return nil, err
	}
	reply, err := database.LookupOperation(ctx, s.db, req)
	if err != nil {
		return nil, placementError(ctx, "LookupOperation", err)
	}
	return reply, nil
}

func (s *storageRPC) DescribeObject(ctx context.Context, req *pb.DescribeObjectRequest) (*pb.DescribeObjectResponse, error) {
	if req.GetObjectId() == "" {
		return nil, invalidExecution()
	}
	reply, err := database.DescribeObject(ctx, s.db, req.ObjectId)
	if err != nil {
		return nil, placementError(ctx, "DescribeObject", err)
	}
	return reply, nil
}

func (s *storageRPC) ReadObject(ctx context.Context, req *pb.ReadObjectRequest) (*pb.ReadObjectResponse, error) {
	if req.GetObjectId() == "" {
		return nil, invalidExecution()
	}
	reply, err := database.ReadObject(ctx, s.db, req.ObjectId)
	if err != nil {
		return nil, placementError(ctx, "ReadObject", err)
	}
	return reply, nil
}

func validOwner(owner *pb.Owner) bool {
	return owner.GetObjectId() != "" && owner.GetWorkerId() != "" && owner.GetEpoch() != 0
}

func validateWorkerOperation(owner *pb.Owner, op *pb.LookupOperationRequest, token []byte) error {
	if err := validateOperation(op); err != nil {
		return err
	}
	create, invoke := op.GetCreate(), op.GetInvoke()
	if create != nil {
		if create.ObjectId != owner.ObjectId {
			return invalidExecution()
		}
		if len(token) == 0 {
			return rpcError(codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
		}
	} else if invoke.ObjectId != owner.ObjectId || len(token) != 0 {
		return invalidExecution()
	}
	return nil
}

func validateOperation(op *pb.LookupOperationRequest) error {
	if create := op.GetCreate(); create != nil {
		return validateCreateOperation(create)
	}
	invoke := op.GetInvoke()
	if invoke.GetObjectId() == "" || invoke.GetRequestId() == "" || invoke.GetMethod() == "" || invoke.GetArgument() == nil {
		return invalidExecution()
	}
	return validateOperationInput(len(invoke.ObjectId)+len(invoke.RequestId)+len(invoke.Method), invoke.Argument)
}

func validateCreateOperation(op *pb.CreateOperation) error {
	if op.GetObjectId() == "" || op.GetRequestId() == "" || op.GetType() == "" || op.GetVersion() == "" || op.GetInput() == nil {
		return invalidExecution()
	}
	return validateOperationInput(len(op.ObjectId)+len(op.RequestId)+len(op.Type)+len(op.Version), op.Input)
}

func validateOperationInput(metadata int, value *pb.JsonValue) error {
	if metadata+len(value.Utf8) > maxOperationBytes {
		return executionLimit()
	}
	if !jsonvalue.Valid(value) {
		return invalidExecution()
	}
	return nil
}

func validateCommitChanges(outcome *pb.OperationResult, changes []*pb.KeyChange) error {
	switch result := outcome.GetOutcome().(type) {
	case *pb.OperationResult_Result:
		if result.Result == nil {
			return invalidExecution()
		}
		if err := validateOperationInput(0, result.Result); err != nil {
			return err
		}
	case *pb.OperationResult_DomainRejection:
		if len(changes) != 0 {
			return invalidExecution()
		}
		if len(result.DomainRejection) > maxOperationBytes {
			return executionLimit()
		}
	default:
		return invalidExecution()
	}
	size := 0
	keys := make(map[string]struct{}, len(changes))
	for _, change := range changes {
		if change == nil {
			return invalidExecution()
		}
		size += len(change.Key) + len(change.GetValue().GetUtf8())
		if len(change.Key) > 256 || size > database.MaxKVBytes {
			return executionLimit()
		}
		if _, exists := keys[change.Key]; exists || !jsonvalue.Valid(change.Value) {
			return invalidExecution()
		}
		keys[change.Key] = struct{}{}
	}
	return nil
}

func invalidExecution() error {
	return rpcError(codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
}

func executionLimit() error {
	return rpcError(codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED)
}
