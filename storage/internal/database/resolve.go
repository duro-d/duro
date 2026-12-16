package database

import (
	"context"
	"errors"
	"math"
	"strconv"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/emptypb"
)

var ErrCommitUnresolved = errors.New("commit outcome cannot be established")

func ResolveCommit(ctx context.Context, db *pgxpool.Pool, req *pb.ResolveCommitRequest) (*pb.ResolveCommitResponse, error) {
	var observation *pb.LookupOperationResponse
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
			return err
		}
		object, err := lockObject(ctx, tx, req.Owner.ObjectId, false)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrCommitUnresolved
		}
		if err != nil {
			return err
		}

		completed, err := lookupReceipt(ctx, tx, object.id, req.Operation)
		// A receipt for different parameters does not prove this attempt committed.
		if err != nil && !errors.Is(err, ErrRequestConflict) {
			return err
		}
		if completed != nil {
			observation = &pb.LookupOperationResponse{
				Observation: &pb.LookupOperationResponse_Completed{Completed: completed},
			}
			return nil
		}

		if err := fenceCommitRevision(ctx, tx, object, req.Owner, req.ExpectedRevision); err != nil {
			return err
		}
		observation = &pb.LookupOperationResponse{
			Observation: &pb.LookupOperationResponse_Absent{Absent: &emptypb.Empty{}},
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &pb.ResolveCommitResponse{Resolution: observation}, nil
}

// An existing generation identifies one owner. A revoked owner and an older
// revision cannot pass CommitExecution's checks, so neither needs a write.
func fenceCommitRevision(ctx context.Context, tx pgx.Tx, object lockedObject, owner *pb.Owner, expected uint64) error {
	switch {
	case object.epoch < owner.Epoch:
		return ErrCommitUnresolved
	case object.epoch > owner.Epoch || string(object.worker) != owner.WorkerId:
		return nil
	case object.revision < expected:
		return ErrCommitUnresolved
	case object.revision > expected:
		return nil
	case object.revision == math.MaxUint64:
		return ErrCommitUnresolved
	}

	// Do not test lease expiry here. A later renewal could let the old
	// request reach CommitExecution, which must see the increased revision.
	result, err := tx.Exec(ctx, `
		UPDATE objects SET revision = revision + 1
		WHERE id = $1 AND epoch = $2::text::numeric AND revision = $3::text::numeric AND worker_id = $4`,
		object.id, strconv.FormatUint(owner.Epoch, 10), strconv.FormatUint(expected, 10), []byte(owner.WorkerId))
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return ErrCommitUnresolved
	}
	return nil
}
