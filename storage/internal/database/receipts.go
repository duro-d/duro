package database

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/api/jsonvalue"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

func operationIDs(op *pb.LookupOperationRequest) (objectID, requestID string) {
	if create := op.GetCreate(); create != nil {
		return create.ObjectId, create.RequestId
	}
	invoke := op.GetInvoke()
	return invoke.GetObjectId(), invoke.GetRequestId()
}

func sameCreate(a, b *pb.CreateOperation) bool {
	return a != nil && b != nil && a.ObjectId == b.ObjectId && a.RequestId == b.RequestId &&
		a.Type == b.Type && a.Version == b.Version && jsonvalue.Equal(a.Input, b.Input)
}

func sameOperation(a, b *pb.LookupOperationRequest) bool {
	if create := b.GetCreate(); create != nil {
		return sameCreate(a.GetCreate(), create)
	}
	left, right := a.GetInvoke(), b.GetInvoke()
	return left != nil && right != nil && left.ObjectId == right.ObjectId && left.RequestId == right.RequestId &&
		left.Method == right.Method && jsonvalue.Equal(left.Argument, right.Argument)
}

func wrapCreate(op *pb.CreateOperation) *pb.LookupOperationRequest {
	return &pb.LookupOperationRequest{Operation: &pb.LookupOperationRequest_Create{Create: op}}
}

// Receipts store LookupOperationRequest to preserve the operation kind.
func lookupReceipt(ctx context.Context, tx pgx.Tx, objectID int64, op *pb.LookupOperationRequest) (*pb.OperationResult, error) {
	wantObject, wantRequest := operationIDs(op)
	key := sha256.Sum256([]byte(wantRequest))
	var requestID, operation, outcome []byte
	err := tx.QueryRow(ctx, `
		SELECT request_id, operation, outcome FROM receipts WHERE object_id = $1 AND request_hash = $2`,
		objectID, key[:]).Scan(&requestID, &operation, &outcome)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, err
	case string(requestID) != wantRequest:
		return nil, ErrPlacementIntegrity
	}
	var stored pb.LookupOperationRequest
	if err := proto.Unmarshal(operation, &stored); err != nil {
		return nil, ErrPlacementIntegrity
	}
	if gotObject, gotRequest := operationIDs(&stored); gotObject != wantObject || gotRequest != wantRequest {
		return nil, ErrPlacementIntegrity
	}
	if !sameOperation(&stored, op) {
		return nil, ErrRequestConflict
	}
	result := &pb.OperationResult{}
	if err := proto.Unmarshal(outcome, result); err != nil || result.Outcome == nil {
		return nil, ErrPlacementIntegrity
	}
	return result, nil
}

func saveReceipt(ctx context.Context, tx pgx.Tx, object lockedObject, req *pb.CommitExecutionRequest, revision uint64) error {
	_, requestID := operationIDs(req.Operation)
	key := sha256.Sum256([]byte(requestID))
	operation, err := proto.Marshal(req.Operation)
	if err != nil {
		return ErrPlacementIntegrity
	}
	outcome, err := proto.Marshal(req.Outcome)
	if err != nil {
		return ErrPlacementIntegrity
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO receipts (object_id, request_hash, request_id, operation, outcome, epoch, revision)
		VALUES ($1, $2, $3, $4, $5, $6::text::numeric, $7::text::numeric)`,
		object.id, key[:], []byte(requestID), operation, outcome,
		strconv.FormatUint(object.epoch, 10), strconv.FormatUint(revision, 10))
	return err
}
