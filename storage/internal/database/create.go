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
	"github.com/duro-d/duro/api/jsonvalue"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	ErrStaleOwner         = errors.New("owner or reservation no longer matches")
	ErrCreatePending      = errors.New("another create is pending")
	ErrObjectExists       = errors.New("object already exists")
	ErrRequestConflict    = errors.New("request ID already used by another operation")
	ErrEpochExhausted     = errors.New("owner epoch exhausted")
	ErrPlacementIntegrity = errors.New("placement integrity check failed")
)

type lockedObject struct {
	id         int64
	published  bool
	epoch      uint64
	worker     []byte
	leaseUntil *time.Time
}

// The object row is the shared lock for reservations, receipts and init commits.
func lockObject(ctx context.Context, tx pgx.Tx, id string, create bool) (lockedObject, error) {
	key := sha256.Sum256([]byte(id))
	var object lockedObject
	if create {
		_, err := tx.Exec(ctx, `
			INSERT INTO objects (object_id, identity_hash) VALUES ($1, $2)
			ON CONFLICT (identity_hash) DO NOTHING`, []byte(id), key[:])
		if err != nil {
			return object, err
		}
	}
	var fullID []byte
	var epoch string
	err := tx.QueryRow(ctx, `
		SELECT id, object_id, published, epoch::text, worker_id, lease_until
		FROM objects WHERE identity_hash = $1 FOR UPDATE`, key[:]).
		Scan(&object.id, &fullID, &object.published, &epoch, &object.worker, &object.leaseUntil)
	if err != nil {
		return object, err
	}
	if string(fullID) != id {
		return object, ErrPlacementIntegrity
	}
	object.epoch, err = strconv.ParseUint(epoch, 10, 64)
	if err != nil {
		return object, ErrPlacementIntegrity
	}
	return object, nil
}

func ReserveCreate(ctx context.Context, db *pgxpool.Pool, req *pb.ReserveCreateRequest) (*pb.ReserveCreateResponse, error) {
	var reply *pb.ReserveCreateResponse
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if err := checkControllerTerm(ctx, tx, req.ControllerTerm); err != nil {
			return err
		}
		op := req.Operation
		object, err := lockObject(ctx, tx, op.ObjectId, true)
		if err != nil {
			return err
		}
		completed, err := createReceipt(ctx, tx, object.id, op)
		switch {
		case err != nil:
			return err
		case completed != nil:
			reply = &pb.ReserveCreateResponse{Outcome: &pb.ReserveCreateResponse_Completed{Completed: completed}}
			return nil
		case object.published:
			return ErrObjectExists
		}

		reservation, err := pendingCreate(ctx, tx, object, op)
		switch {
		case err != nil:
			return err
		case reservation == nil:
			reservation, err = grantCreate(ctx, tx, object, req)
			if err != nil {
				return err
			}
		}
		reply = &pb.ReserveCreateResponse{Outcome: &pb.ReserveCreateResponse_Reservation{Reservation: reservation}}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return reply, nil
}

// Receipts store LookupOperationRequest to preserve the operation kind.
func createReceipt(ctx context.Context, tx pgx.Tx, objectID int64, op *pb.CreateOperation) (*pb.OperationResult, error) {
	key := sha256.Sum256([]byte(op.RequestId))
	var requestID, operation, outcome []byte
	err := tx.QueryRow(ctx, `
		SELECT request_id, operation, outcome FROM receipts WHERE object_id = $1 AND request_hash = $2`,
		objectID, key[:]).Scan(&requestID, &operation, &outcome)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, err
	case string(requestID) != op.RequestId:
		return nil, ErrPlacementIntegrity
	}
	var stored pb.LookupOperationRequest
	if err := proto.Unmarshal(operation, &stored); err != nil {
		return nil, ErrPlacementIntegrity
	}
	if !sameCreate(stored.GetCreate(), op) {
		return nil, ErrRequestConflict
	}
	result := &pb.OperationResult{}
	if err := proto.Unmarshal(outcome, result); err != nil || result.Outcome == nil {
		return nil, ErrPlacementIntegrity
	}
	return result, nil
}

func sameCreate(a, b *pb.CreateOperation) bool {
	return a != nil && a.ObjectId == b.ObjectId && a.RequestId == b.RequestId &&
		a.Type == b.Type && a.Version == b.Version && jsonvalue.Equal(a.Input, b.Input)
}

func pendingCreate(ctx context.Context, tx pgx.Tx, object lockedObject, op *pb.CreateOperation) (*pb.CreateReservation, error) {
	var token, operation, worker []byte
	var epoch string
	err := tx.QueryRow(ctx, `
		SELECT token, operation, worker_id, epoch::text FROM reservations
		WHERE object_id = $1 AND state = 'pending'`, object.id).Scan(&token, &operation, &worker, &epoch)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, err
	case object.leaseUntil == nil || !bytes.Equal(worker, object.worker) || epoch != strconv.FormatUint(object.epoch, 10):
		return nil, ErrPlacementIntegrity
	}
	stored := &pb.CreateOperation{}
	if err := proto.Unmarshal(operation, stored); err != nil {
		return nil, ErrPlacementIntegrity
	}
	if !sameCreate(stored, op) {
		return nil, ErrCreatePending
	}
	return makeReservation(stored, token, string(worker), object.epoch, *object.leaseUntil), nil
}

func grantCreate(ctx context.Context, tx pgx.Tx, object lockedObject, req *pb.ReserveCreateRequest) (*pb.CreateReservation, error) {
	op := req.Operation
	used, err := checkReservationToken(ctx, tx, req.ReservationToken)
	if err != nil {
		return nil, err
	}
	if used {
		return nil, ErrStaleOwner
	}

	packageID, err := findCreatePackage(ctx, tx, op)
	if err != nil {
		return nil, err
	}
	if object.epoch == math.MaxUint64 {
		return nil, ErrEpochExhausted
	}
	epoch := object.epoch + 1
	epochText := strconv.FormatUint(epoch, 10)
	operation, err := proto.Marshal(op)
	if err != nil {
		return nil, ErrPlacementIntegrity
	}
	key := sha256.Sum256(req.ReservationToken)
	worker := []byte(req.TargetWorkerId)
	insert, err := tx.Exec(ctx, `
		INSERT INTO reservations (token_hash, token, object_id, worker_id, epoch, operation)
		VALUES ($1, $2, $3, $4, $5::text::numeric, $6)
		ON CONFLICT (token_hash) DO NOTHING`, key[:], req.ReservationToken, object.id, worker, epochText, operation)
	if err != nil {
		return nil, err
	}
	if insert.RowsAffected() == 0 {
		used, err := checkReservationToken(ctx, tx, req.ReservationToken)
		if err != nil {
			return nil, err
		}
		if used {
			return nil, ErrStaleOwner
		}
		return nil, ErrPlacementIntegrity
	}

	var leaseUntil time.Time
	err = tx.QueryRow(ctx, `
		UPDATE objects SET package_id = $2, worker_id = $3, epoch = $4::text::numeric, revision = 0,
		    lease_until = clock_timestamp() + interval '9 seconds' WHERE id = $1 RETURNING lease_until`,
		object.id, packageID, worker, epochText).Scan(&leaseUntil)
	if err != nil {
		return nil, err
	}
	return makeReservation(op, req.ReservationToken, req.TargetWorkerId, epoch, leaseUntil), nil
}

func findCreatePackage(ctx context.Context, tx pgx.Tx, op *pb.CreateOperation) (int64, error) {
	key := packageKey(&pb.CodeRef{Type: op.Type, Version: op.Version})
	var id int64
	var kind, version []byte
	err := tx.QueryRow(ctx, "SELECT id, type, version FROM packages WHERE identity_hash = $1", key[:]).
		Scan(&id, &kind, &version)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return 0, ErrPackageNotFound
	case err != nil:
		return 0, err
	case string(kind) != op.Type || string(version) != op.Version:
		return 0, ErrPlacementIntegrity
	default:
		return id, nil
	}
}

func checkReservationToken(ctx context.Context, tx pgx.Tx, token []byte) (bool, error) {
	key := sha256.Sum256(token)
	var stored []byte
	err := tx.QueryRow(ctx, "SELECT token FROM reservations WHERE token_hash = $1", key[:]).Scan(&stored)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	case !bytes.Equal(stored, token):
		return false, ErrPlacementIntegrity
	default:
		return true, nil
	}
}

func makeReservation(op *pb.CreateOperation, token []byte, worker string, epoch uint64, leaseUntil time.Time) *pb.CreateReservation {
	return &pb.CreateReservation{
		Operation: op, ReservationToken: token,
		Lease: &pb.OwnerLease{
			Owner:      &pb.Owner{ObjectId: op.ObjectId, WorkerId: worker, Epoch: epoch},
			LeaseUntil: timestamppb.New(leaseUntil),
		},
	}
}

func AbandonCreate(ctx context.Context, db *pgxpool.Pool, req *pb.AbandonCreateRequest) error {
	return pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if err := checkControllerTerm(ctx, tx, req.ControllerTerm); err != nil {
			return err
		}
		owner := req.Owner
		object, err := lockObject(ctx, tx, owner.ObjectId, false)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrStaleOwner
		case err != nil:
			return err
		}

		key := sha256.Sum256(req.ReservationToken)
		var token, worker, operation []byte
		var id int64
		var epoch, state string
		err = tx.QueryRow(ctx, `
			SELECT token, object_id, worker_id, epoch::text, operation, state
			FROM reservations WHERE token_hash = $1`, key[:]).
			Scan(&token, &id, &worker, &epoch, &operation, &state)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrStaleOwner
		case err != nil:
			return err
		case !bytes.Equal(token, req.ReservationToken):
			return ErrPlacementIntegrity
		case id != object.id || string(worker) != owner.WorkerId || epoch != strconv.FormatUint(owner.Epoch, 10):
			return ErrStaleOwner
		}
		var stored pb.CreateOperation
		if err := proto.Unmarshal(operation, &stored); err != nil || stored.ObjectId != owner.ObjectId {
			return ErrPlacementIntegrity
		}
		switch {
		case stored.RequestId != req.RequestId:
			return ErrStaleOwner
		case state == "abandoned":
			return nil
		case state != "pending" || object.published || object.epoch != owner.Epoch ||
			object.leaseUntil == nil || string(object.worker) != owner.WorkerId:
			return ErrStaleOwner
		}

		// Check the receipt even for a rejected init that left the object unpublished.
		completed, err := createReceipt(ctx, tx, object.id, &stored)
		if err != nil {
			return err
		}
		if completed != nil {
			return ErrStaleOwner
		}
		if _, err := tx.Exec(ctx, "UPDATE reservations SET state = 'abandoned' WHERE token_hash = $1", key[:]); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE objects SET package_id = NULL, worker_id = NULL, lease_until = NULL WHERE id = $1", id)
		return err
	})
}
