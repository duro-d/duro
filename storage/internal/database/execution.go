package database

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"strconv"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

const MaxKVBytes = 1 << 20

var (
	ErrObjectNotFound    = errors.New("published object not found")
	ErrKVLimit           = errors.New("object KV size limit exceeded")
	ErrRevisionExhausted = errors.New("object revision exhausted")
)

type executionAccess struct {
	tokenHash        []byte
	reservationState string
	live             bool
}

// Call under the object lock, which also serializes AbandonCreate and grants.
func authorizeExecution(ctx context.Context, tx pgx.Tx, object lockedObject, owner *pb.Owner, op *pb.LookupOperationRequest, token []byte) (executionAccess, error) {
	var access executionAccess
	if owner.Epoch != object.epoch {
		return access, ErrStaleOwner
	}
	create := op.GetCreate()
	if create != nil {
		key := sha256.Sum256(token)
		var storedToken, worker, operation []byte
		var storedID int64
		var epoch string
		err := tx.QueryRow(ctx, `
			SELECT token, object_id, worker_id, epoch::text, operation, state
			FROM reservations WHERE token_hash = $1`, key[:]).
			Scan(&storedToken, &storedID, &worker, &epoch, &operation, &access.reservationState)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return access, ErrStaleOwner
		case err != nil:
			return access, err
		case !bytes.Equal(storedToken, token):
			return access, ErrPlacementIntegrity
		case storedID != object.id || string(worker) != owner.WorkerId ||
			epoch != strconv.FormatUint(owner.Epoch, 10) || access.reservationState == "abandoned":
			return access, ErrStaleOwner
		}
		var stored pb.CreateOperation
		if err := proto.Unmarshal(operation, &stored); err != nil {
			return access, ErrPlacementIntegrity
		}
		if stored.RequestId != create.RequestId {
			return access, ErrStaleOwner
		}
		access.tokenHash = key[:]
		// A rejected init has a completed token and receipt but no owner lease.
		if access.reservationState == "completed" && !object.published {
			return access, nil
		}
	}
	if object.leaseUntil == nil || string(object.worker) != owner.WorkerId {
		return access, ErrStaleOwner
	}
	var err error
	access.live, err = leaseLive(ctx, tx, object)
	if err != nil {
		return access, err
	}
	if !access.live {
		return access, ErrStaleOwner
	}
	return access, nil
}

func checkExecutionPhase(ctx context.Context, tx pgx.Tx, object lockedObject, op *pb.LookupOperationRequest, access executionAccess) error {
	if create := op.GetCreate(); create != nil {
		if object.published || access.reservationState != "pending" {
			return ErrStaleOwner
		}
		_, err := pendingCreate(ctx, tx, object, create)
		if errors.Is(err, ErrCreatePending) {
			return ErrStaleOwner
		}
		return err
	}
	if !object.published {
		return ErrObjectNotFound
	}
	return nil
}

func loadPinnedManifest(ctx context.Context, tx pgx.Tx, object lockedObject) (*pb.CodeManifest, error) {
	if object.packageID == nil {
		return nil, ErrPlacementIntegrity
	}
	var raw, kind, version, digest []byte
	err := tx.QueryRow(ctx, "SELECT manifest, type, version, sha256 FROM packages WHERE id = $1", *object.packageID).
		Scan(&raw, &kind, &version, &digest)
	if err != nil {
		return nil, err
	}
	manifest := &pb.CodeManifest{}
	if err := proto.Unmarshal(raw, manifest); err != nil {
		return nil, ErrPlacementIntegrity
	}
	code := manifest.GetCode()
	if code == nil || code.Type != string(kind) || code.Version != string(version) || !bytes.Equal(code.Sha256, digest) {
		return nil, ErrPlacementIntegrity
	}
	return manifest, nil
}

func CommitExecution(ctx context.Context, db *pgxpool.Pool, req *pb.CommitExecutionRequest) (*pb.CommitExecutionResponse, error) {
	var reply *pb.CommitExecutionResponse
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
			return err
		}
		object, err := lockObject(ctx, tx, req.Owner.ObjectId, false)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrStaleOwner
		}
		if err != nil {
			return err
		}
		access, err := authorizeExecution(ctx, tx, object, req.Owner, req.Operation, req.ReservationToken)
		if err != nil {
			return err
		}
		if object.published {
			transfer, err := currentTransfer(ctx, tx, object.id, req.Owner.ObjectId)
			if err != nil {
				return err
			}
			if transfer.move.GetPhase() == activating {
				return ErrStaleOwner
			}
		}
		completed, err := lookupReceipt(ctx, tx, object.id, req.Operation)
		if err != nil {
			return err
		}
		if completed != nil {
			reply = &pb.CommitExecutionResponse{Outcome: completed}
			return nil
		}
		if !access.live {
			return ErrStaleOwner
		}
		if err := checkExecutionPhase(ctx, tx, object, req.Operation, access); err != nil {
			return err
		}
		manifest, err := loadPinnedManifest(ctx, tx, object)
		if err != nil {
			return err
		}
		code := manifest.Code
		if req.ExpectedRevision != object.revision || req.Code.Type != code.Type ||
			req.Code.Version != code.Version || !bytes.Equal(req.Code.Sha256, code.Sha256) {
			return ErrStaleOwner
		}
		if object.revision == math.MaxUint64 {
			return ErrRevisionExhausted
		}
		next := object.revision + 1
		size, err := applyChanges(ctx, tx, object, req.Changes)
		if err != nil {
			return err
		}
		if err := saveReceipt(ctx, tx, object, req, next); err != nil {
			return err
		}
		if err := finishExecution(ctx, tx, object, access, req, next, size); err != nil {
			return err
		}
		reply = &pb.CommitExecutionResponse{Outcome: req.Outcome, AppliedRevision: next}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return reply, nil
}

func applyChanges(ctx context.Context, tx pgx.Tx, object lockedObject, changes []*pb.KeyChange) (int, error) {
	size := object.kvBytes
	if len(changes) == 0 {
		return size, nil
	}
	keys := make([][]byte, 0, len(changes))
	putKeys, values, deleted := make([][]byte, 0, len(changes)), make([][]byte, 0, len(changes)), make([][]byte, 0, len(changes))
	for _, change := range changes {
		key := []byte(change.Key)
		keys = append(keys, key)
		if change.Value == nil {
			deleted = append(deleted, key)
			continue
		}
		putKeys = append(putKeys, key)
		values = append(values, change.Value.Utf8)
		size += len(key) + len(change.Value.Utf8)
	}
	var replaced int
	err := tx.QueryRow(ctx, `
		SELECT coalesce(sum(octet_length(key) + octet_length(value)), 0)
		FROM object_kv WHERE object_id = $1 AND key = ANY($2::bytea[])`, object.id, keys).Scan(&replaced)
	if err != nil {
		return 0, err
	}
	size -= replaced
	if size < 0 {
		return 0, ErrPlacementIntegrity
	}
	if size > MaxKVBytes {
		return 0, ErrKVLimit
	}
	if len(deleted) != 0 {
		if _, err := tx.Exec(ctx, "DELETE FROM object_kv WHERE object_id = $1 AND key = ANY($2::bytea[])", object.id, deleted); err != nil {
			return 0, err
		}
	}
	if len(putKeys) != 0 {
		_, err := tx.Exec(ctx, `
			INSERT INTO object_kv (object_id, key, value)
			SELECT $1, key, value FROM unnest($2::bytea[], $3::bytea[]) AS changes(key, value)
			ON CONFLICT (object_id, key) DO UPDATE SET value = EXCLUDED.value`, object.id, putKeys, values)
		if err != nil {
			return 0, err
		}
	}
	return size, nil
}

func finishExecution(ctx context.Context, tx pgx.Tx, object lockedObject, access executionAccess, req *pb.CommitExecutionRequest, next uint64, size int) error {
	creating := req.Operation.GetCreate() != nil
	_, rejection := req.Outcome.Outcome.(*pb.OperationResult_DomainRejection)
	release := creating && rejection
	publish := object.published || creating && !rejection
	if creating {
		result, err := tx.Exec(ctx, "UPDATE reservations SET state = 'completed' WHERE token_hash = $1 AND state = 'pending'", access.tokenHash)
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return ErrStaleOwner
		}
	}
	// The clock is checked after preparing KV and the receipt, before allowing commit.
	result, err := tx.Exec(ctx, `
		UPDATE objects SET revision = $2::text::numeric, kv_bytes = $3, published = $4,
			package_id = CASE WHEN $5 THEN NULL ELSE package_id END,
			worker_id = CASE WHEN $5 THEN NULL ELSE worker_id END,
			lease_until = CASE WHEN $5 THEN NULL ELSE lease_until END
		WHERE id = $1 AND epoch = $6::text::numeric AND revision = $7::text::numeric
			AND worker_id = $8 AND lease_until > clock_timestamp()`, object.id,
		strconv.FormatUint(next, 10), size, publish, release, strconv.FormatUint(object.epoch, 10),
		strconv.FormatUint(object.revision, 10), []byte(req.Owner.WorkerId))
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return ErrStaleOwner
	}
	return nil
}
