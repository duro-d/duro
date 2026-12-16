package database

import (
	"context"
	"errors"
	"strconv"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/emptypb"
)

func BeginTransfer(ctx context.Context, db *pgxpool.Pool, req *pb.BeginTransferRequest) (*pb.PlacementTransfer, error) {
	return changeTransfer(ctx, db, req.ControllerTerm, req.ObjectId, ErrObjectNotFound,
		func(tx pgx.Tx, object lockedObject, current storedTransfer) (*pb.PlacementTransfer, error) {
			source := object.ownerLease(req.ObjectId)
			move := current.move
			if move.GetTransitionId() == req.TransitionId {
				if !sameOwner(move.GetSource().GetOwner(), req.Source) || move.TargetWorkerId != req.TargetWorkerId ||
					!sameReplacement(current.replaces, req.ReplacesTransitionId) {
					return nil, ErrStaleOwner
				}
				return move, nil
			}
			if !sameOwner(source.GetOwner(), req.Source) {
				return nil, ErrStaleOwner
			}
			if req.ReplacesTransitionId != nil {
				if move.GetPhase() != activating || move.GetTransitionId() != req.GetReplacesTransitionId() ||
					!sameOwner(move.GetTarget().GetOwner(), req.Source) {
					return nil, ErrStaleOwner
				}
				live, err := leaseLive(ctx, tx, object)
				if err != nil {
					return nil, err
				}
				if live {
					return nil, ErrStaleOwner
				}
			} else if move != nil && move.Phase != complete {
				return nil, ErrStaleOwner
			}

			next := &pb.PlacementTransfer{
				ObjectId: req.ObjectId, TransitionId: req.TransitionId, TargetWorkerId: req.TargetWorkerId,
				Source: source, Phase: draining,
			}
			if source == nil || req.ReplacesTransitionId != nil {
				lease, err := grantTransferLease(ctx, tx, object, req.ObjectId, req.TargetWorkerId)
				if err != nil {
					return nil, err
				}
				next.Phase, next.Target = activating, lease
			}
			if move != nil {
				if _, err := tx.Exec(ctx, "UPDATE transfers SET is_current = false WHERE object_id = $1 AND is_current", object.id); err != nil {
					return nil, err
				}
			}
			if err := insertTransfer(ctx, tx, object.id, next, req.ReplacesTransitionId); err != nil {
				return nil, err
			}
			return next, nil
		})
}

func sameReplacement(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func FenceTransfer(ctx context.Context, db *pgxpool.Pool, req *pb.FenceTransferRequest) (*pb.PlacementTransfer, error) {
	return changeTransfer(ctx, db, req.ControllerTerm, req.Source.ObjectId, ErrStaleOwner,
		func(tx pgx.Tx, object lockedObject, current storedTransfer) (*pb.PlacementTransfer, error) {
			move := current.move
			if move.GetTransitionId() != req.TransitionId || !sameOwner(move.GetSource().GetOwner(), req.Source) {
				return nil, ErrStaleOwner
			}
			if move.Phase != draining {
				return move, nil
			}
			if !sameOwner(object.ownerLease(req.Source.ObjectId).GetOwner(), req.Source) {
				return nil, ErrStaleOwner
			}
			if req.GetRequireExpiredLease() != nil {
				live, err := leaseLive(ctx, tx, object)
				if err != nil {
					return nil, err
				}
				if live {
					return nil, ErrPlacementUnavailable
				}
			}
			target, err := grantTransferLease(ctx, tx, object, move.ObjectId, move.TargetWorkerId)
			if err != nil {
				return nil, err
			}
			move.Phase, move.Target = activating, target
			result, err := tx.Exec(ctx, `
				UPDATE transfers SET phase = $2, target_epoch = $3::text::numeric, target_until = $4
				WHERE object_id = $1 AND is_current AND phase = $5`, object.id, int16(activating),
				strconv.FormatUint(target.Owner.Epoch, 10), target.LeaseUntil.AsTime(), int16(draining))
			if err != nil {
				return nil, err
			}
			if result.RowsAffected() != 1 {
				return nil, ErrPlacementIntegrity
			}
			return move, nil
		})
}

func FinishTransfer(ctx context.Context, db *pgxpool.Pool, req *pb.FinishTransferRequest) error {
	_, err := changeTransfer(ctx, db, req.ControllerTerm, req.ActivatedOwner.ObjectId, ErrStaleOwner,
		func(tx pgx.Tx, object lockedObject, current storedTransfer) (*pb.PlacementTransfer, error) {
			move := current.move
			owner := req.ActivatedOwner
			if move.GetTransitionId() != req.TransitionId || !sameOwner(move.GetTarget().GetOwner(), owner) ||
				!sameOwner(object.ownerLease(owner.ObjectId).GetOwner(), owner) {
				return nil, ErrStaleOwner
			}
			if move.Phase == complete {
				return move, nil
			}
			result, err := tx.Exec(ctx, `
				UPDATE transfers SET phase = $2
				WHERE object_id = $1 AND is_current AND phase = $3 AND EXISTS (
				    SELECT 1 FROM objects WHERE id = $1 AND lease_until > clock_timestamp()
				)`, object.id, int16(complete), int16(activating))
			if err != nil {
				return nil, err
			}
			if result.RowsAffected() != 1 {
				return nil, ErrStaleOwner
			}
			move.Phase = complete
			return move, nil
		})
	return err
}

func changeTransfer(ctx context.Context, db *pgxpool.Pool, term uint64, id string, missing error,
	change func(pgx.Tx, lockedObject, storedTransfer) (*pb.PlacementTransfer, error)) (*pb.PlacementTransfer, error) {
	var reply *pb.PlacementTransfer
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
			return err
		}
		if err := checkControllerTerm(ctx, tx, term); err != nil {
			return err
		}
		object, err := lockObject(ctx, tx, id, false)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && !object.published {
			return missing
		}
		if err != nil {
			return err
		}
		current, err := currentTransfer(ctx, tx, object.id, id)
		if err != nil {
			return err
		}
		reply, err = change(tx, object, current)
		return err
	})
	if err != nil {
		return nil, err
	}
	return reply, nil
}

func CheckDrain(ctx context.Context, db *pgxpool.Pool, req *pb.CheckDrainRequest) (*pb.PlacementTransfer, error) {
	return observeObject(ctx, db, req.Source.ObjectId, func(tx pgx.Tx, object lockedObject, found bool) (*pb.PlacementTransfer, error) {
		if !found || !object.published {
			return nil, ErrStaleOwner
		}
		record, err := currentTransfer(ctx, tx, object.id, req.Source.ObjectId)
		if err != nil {
			return nil, err
		}
		move := record.move
		if move.GetTransitionId() != req.TransitionId || !sameOwner(move.GetSource().GetOwner(), req.Source) {
			return nil, ErrStaleOwner
		}
		return move, nil
	})
}

func GetOwner(ctx context.Context, db *pgxpool.Pool, id string) (*pb.GetOwnerResponse, error) {
	return observeObject(ctx, db, id, func(tx pgx.Tx, object lockedObject, found bool) (*pb.GetOwnerResponse, error) {
		if !found || !object.published {
			return nil, ErrObjectNotFound
		}
		record, err := currentTransfer(ctx, tx, object.id, id)
		if err != nil {
			return nil, err
		}
		if record.move != nil && record.move.Phase != complete {
			return nil, ErrPlacementUnavailable
		}
		lease := object.ownerLease(id)
		if lease == nil {
			return &pb.GetOwnerResponse{Assignment: &pb.GetOwnerResponse_Unassigned{Unassigned: &emptypb.Empty{}}}, nil
		}
		live, err := leaseLive(ctx, tx, object)
		if err != nil {
			return nil, err
		}
		if !live {
			return nil, ErrPlacementUnavailable
		}
		return &pb.GetOwnerResponse{Assignment: &pb.GetOwnerResponse_Active{Active: lease}}, nil
	})
}
