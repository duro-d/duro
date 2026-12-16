package database

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"strconv"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	draining   = pb.TransferPhase_TRANSFER_PHASE_DRAINING
	activating = pb.TransferPhase_TRANSFER_PHASE_ACTIVATING
	complete   = pb.TransferPhase_TRANSFER_PHASE_COMPLETE
)

var ErrPlacementUnavailable = errors.New("placement cannot be used in its current state")

type storedTransfer struct {
	move     *pb.PlacementTransfer
	replaces *string
}

func currentTransfer(ctx context.Context, tx pgx.Tx, objectID int64, id string) (storedTransfer, error) {
	var record storedTransfer

	var transition, target, source, replaces []byte
	var sourceEpoch, targetEpoch *string
	var sourceUntil, targetUntil *time.Time
	var phase int16
	err := tx.QueryRow(ctx, `
		SELECT transition_id, phase, replaces_id, source_worker, source_epoch::text, source_until,
		       target_worker, target_epoch::text, target_until
		FROM transfers WHERE object_id = $1 AND is_current`, objectID).
		Scan(&transition, &phase, &replaces, &source, &sourceEpoch, &sourceUntil, &target, &targetEpoch, &targetUntil)
	if errors.Is(err, pgx.ErrNoRows) {
		return record, nil
	}
	if err != nil {
		return record, err
	}
	move, err := decodeTransfer(id, string(transition), string(target), phase,
		string(source), sourceEpoch, sourceUntil, targetEpoch, targetUntil)
	if err != nil {
		return record, err
	}
	if replaces != nil {
		value := string(replaces)
		record.replaces = &value
	}
	record.move = move
	return record, nil
}

func decodeTransfer(id, transition, target string, phase int16, source string,
	sourceEpoch *string, sourceUntil *time.Time, targetEpoch *string, targetUntil *time.Time) (*pb.PlacementTransfer, error) {
	move := &pb.PlacementTransfer{ObjectId: id, TransitionId: transition, TargetWorkerId: target, Phase: pb.TransferPhase(phase)}
	var err error
	if sourceEpoch != nil {
		move.Source, err = decodeLease(id, source, *sourceEpoch, sourceUntil)
		if err != nil {
			return nil, err
		}
	}
	if targetEpoch != nil {
		move.Target, err = decodeLease(id, target, *targetEpoch, targetUntil)
		if err != nil {
			return nil, err
		}
	}
	return move, nil
}

func decodeLease(id, worker, epoch string, until *time.Time) (*pb.OwnerLease, error) {
	generation, err := strconv.ParseUint(epoch, 10, 64)
	if err != nil || until == nil {
		return nil, ErrPlacementIntegrity
	}
	return ownerLease(id, worker, generation, *until), nil
}

func ownerLease(id, worker string, epoch uint64, until time.Time) *pb.OwnerLease {
	return &pb.OwnerLease{
		Owner:      &pb.Owner{ObjectId: id, WorkerId: worker, Epoch: epoch},
		LeaseUntil: timestamppb.New(until),
	}
}

func (object lockedObject) ownerLease(id string) *pb.OwnerLease {
	if object.leaseUntil == nil {
		return nil
	}
	return ownerLease(id, string(object.worker), object.epoch, *object.leaseUntil)
}

func sameOwner(a, b *pb.Owner) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.ObjectId == b.ObjectId && a.WorkerId == b.WorkerId && a.Epoch == b.Epoch
}

func leaseLive(ctx context.Context, tx pgx.Tx, object lockedObject) (bool, error) {
	if object.leaseUntil == nil {
		return false, nil
	}
	var live bool
	err := tx.QueryRow(ctx, "SELECT lease_until > clock_timestamp() FROM objects WHERE id = $1", object.id).Scan(&live)
	return live, err
}

func grantTransferLease(ctx context.Context, tx pgx.Tx, object lockedObject, id, worker string) (*pb.OwnerLease, error) {
	if object.epoch == math.MaxUint64 {
		return nil, ErrEpochExhausted
	}
	var until time.Time
	err := tx.QueryRow(ctx, `
		UPDATE objects SET worker_id = $2, epoch = epoch + 1, revision = 1,
		    lease_until = clock_timestamp() + interval '9 seconds' WHERE id = $1 RETURNING lease_until`,
		object.id, []byte(worker)).Scan(&until)
	if err != nil {
		return nil, err
	}
	return ownerLease(id, worker, object.epoch+1, until), nil
}

func insertTransfer(ctx context.Context, tx pgx.Tx, id int64, move *pb.PlacementTransfer, replaces *string) error {
	var replaced, source []byte
	var sourceEpoch, targetEpoch *string
	var sourceUntil, targetUntil *time.Time
	if replaces != nil {
		replaced = []byte(*replaces)
	}
	if move.Source != nil {
		source = []byte(move.Source.Owner.WorkerId)
		epoch, until := strconv.FormatUint(move.Source.Owner.Epoch, 10), move.Source.LeaseUntil.AsTime()
		sourceEpoch, sourceUntil = &epoch, &until
	}
	if move.Target != nil {
		epoch, until := strconv.FormatUint(move.Target.Owner.Epoch, 10), move.Target.LeaseUntil.AsTime()
		targetEpoch, targetUntil = &epoch, &until
	}
	key := sha256.Sum256([]byte(move.TransitionId))
	result, err := tx.Exec(ctx, `
		INSERT INTO transfers (transition_hash, transition_id, object_id, phase, replaces_id,
		    source_worker, source_epoch, source_until, target_worker, target_epoch, target_until)
		VALUES ($1, $2, $3, $4, $5, $6, $7::text::numeric, $8, $9, $10::text::numeric, $11)
		ON CONFLICT (transition_hash) DO NOTHING`, key[:], []byte(move.TransitionId), id,
		int16(move.Phase), replaced, source, sourceEpoch, sourceUntil, []byte(move.TargetWorkerId), targetEpoch, targetUntil)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 1 {
		return nil
	}
	var fullID []byte
	if err := tx.QueryRow(ctx, "SELECT transition_id FROM transfers WHERE transition_hash = $1", key[:]).Scan(&fullID); err != nil {
		return err
	}
	if !bytes.Equal(fullID, []byte(move.TransitionId)) {
		return ErrPlacementIntegrity
	}
	return ErrStaleOwner
}
