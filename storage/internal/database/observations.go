package database

import (
	"context"
	"errors"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/emptypb"
)

func LoadExecution(ctx context.Context, db *pgxpool.Pool, req *pb.LoadExecutionRequest) (*pb.LoadExecutionResponse, error) {
	return observeObject(ctx, db, req.Owner.ObjectId, func(tx pgx.Tx, object lockedObject, found bool) (*pb.LoadExecutionResponse, error) {
		if !found {
			return nil, ErrStaleOwner
		}
		access, err := authorizeExecution(ctx, tx, object, req.Owner, req.Operation, req.ReservationToken)
		if err != nil {
			return nil, err
		}
		if err := checkLoadTransfer(ctx, tx, object, req); err != nil {
			return nil, err
		}
		if req.Operation != nil {
			completed, err := lookupReceipt(ctx, tx, object.id, req.Operation)
			if err != nil {
				return nil, err
			}
			if completed != nil {
				return &pb.LoadExecutionResponse{Observation: &pb.LoadExecutionResponse_Completed{Completed: completed}}, nil
			}
			if !access.live {
				return nil, ErrStaleOwner
			}
			if err := checkExecutionPhase(ctx, tx, object, req.Operation, access); err != nil {
				return nil, err
			}
		}
		manifest, err := loadPinnedManifest(ctx, tx, object)
		if err != nil {
			return nil, err
		}
		if object.revision == 0 {
			return nil, ErrPlacementIntegrity
		}
		snapshot := &pb.ExecutionSnapshot{
			Owner: req.Owner, Code: manifest.Code, Revision: object.revision, Reserved: !object.published,
		}
		if req.CachedRevision != object.revision {
			snapshot.Data, err = readKV(ctx, tx, object.id)
			if err != nil {
				return nil, err
			}
		}
		return &pb.LoadExecutionResponse{Observation: &pb.LoadExecutionResponse_Snapshot{Snapshot: snapshot}}, nil
	})
}

func DescribeObject(ctx context.Context, db *pgxpool.Pool, id string) (*pb.DescribeObjectResponse, error) {
	return observeObject(ctx, db, id, func(tx pgx.Tx, object lockedObject, found bool) (*pb.DescribeObjectResponse, error) {
		if !found || !object.published {
			return nil, ErrObjectNotFound
		}
		manifest, err := loadPinnedManifest(ctx, tx, object)
		if err != nil {
			return nil, err
		}
		return &pb.DescribeObjectResponse{ObjectId: id, Code: manifest.Code, Methods: manifest.Methods}, nil
	})
}

func ReadObject(ctx context.Context, db *pgxpool.Pool, id string) (*pb.ReadObjectResponse, error) {
	return observeObject(ctx, db, id, func(tx pgx.Tx, object lockedObject, found bool) (*pb.ReadObjectResponse, error) {
		if !found || !object.published {
			return nil, ErrObjectNotFound
		}
		return readKV(ctx, tx, object.id)
	})
}

func LookupOperation(ctx context.Context, db *pgxpool.Pool, op *pb.LookupOperationRequest) (*pb.LookupOperationResponse, error) {
	id, _ := operationIDs(op)
	return observeObject(ctx, db, id, func(tx pgx.Tx, object lockedObject, found bool) (*pb.LookupOperationResponse, error) {
		if found {
			completed, err := lookupReceipt(ctx, tx, object.id, op)
			if err != nil {
				return nil, err
			}
			if completed != nil {
				return &pb.LookupOperationResponse{Observation: &pb.LookupOperationResponse_Completed{Completed: completed}}, nil
			}
			if !object.published && object.leaseUntil != nil {
				// For an unpublished object, the only assignment is its open create.
				if op.GetCreate() == nil {
					return nil, ErrCreatePending
				}
				if _, err := pendingCreate(ctx, tx, object, op.GetCreate()); err != nil {
					return nil, err
				}
			}
		}
		return &pb.LookupOperationResponse{Observation: &pb.LookupOperationResponse_Absent{Absent: &emptypb.Empty{}}}, nil
	})
}

// Keep metadata, receipt and KV at one boundary with the current writer.
func observeObject[T any](ctx context.Context, db *pgxpool.Pool, id string, read func(pgx.Tx, lockedObject, bool) (*T, error)) (*T, error) {
	var reply *T
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		object, err := lockObject(ctx, tx, id, false)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		reply, err = read(tx, object, err == nil)
		return err
	})
	if err != nil {
		return nil, err
	}
	return reply, nil
}

func readKV(ctx context.Context, tx pgx.Tx, id int64) (*pb.ReadObjectResponse, error) {
	rows, err := tx.Query(ctx, "SELECT key, value FROM object_kv WHERE object_id = $1", id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	reply := &pb.ReadObjectResponse{Kv: make(map[string]*pb.JsonValue)}
	for rows.Next() {
		var key, value []byte
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		reply.Kv[string(key)] = &pb.JsonValue{Utf8: value}
	}
	return reply, rows.Err()
}

func checkLoadTransfer(ctx context.Context, tx pgx.Tx, object lockedObject, req *pb.LoadExecutionRequest) error {
	if !object.published {
		if req.TransitionId != "" {
			return ErrStaleOwner
		}
		return nil
	}
	record, err := currentTransfer(ctx, tx, object.id, req.Owner.ObjectId)
	if err != nil {
		return err
	}
	move := record.move
	switch move.GetPhase() {
	case draining:
		return ErrStaleOwner
	case activating:
		if req.Operation != nil || req.TransitionId != move.TransitionId ||
			!sameOwner(move.GetTarget().GetOwner(), req.Owner) {
			return ErrStaleOwner
		}
	default:
		if req.TransitionId != "" && (req.Operation != nil ||
			req.TransitionId != move.GetTransitionId() || !sameOwner(move.GetTarget().GetOwner(), req.Owner)) {
			return ErrStaleOwner
		}
	}
	return nil
}
