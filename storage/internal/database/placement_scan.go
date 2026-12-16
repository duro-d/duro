package database

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var (
	ErrPlacementCursor = errors.New("invalid placement filter or cursor")
)

const placementPrefix = 256

// A cursor is a ListPlacementsRequest with the same filter and the last returned
// full object ID in page_token. Page size can change between requests.
func placementPage(req *pb.ListPlacementsRequest) (string, []any, int, error) {
	var filter *pb.ListPlacementsRequest
	var queries []string
	var worker string
	switch {
	case req.GetPending() != nil:
		filter = &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_Pending{Pending: req.GetPending()}}
		queries = []string{
			placementCandidates("JOIN reservations r ON r.object_id = o.id", "r.state = 'pending'"),
			placementCandidates("JOIN transfers t ON t.object_id = o.id", "t.is_current AND t.phase IN (1, 2)"),
		}
	case req.GetExpired() != nil:
		filter = &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_Expired{Expired: req.GetExpired()}}
		queries = []string{placementCandidates("", "o.lease_until <= statement_timestamp()")}
	case req.GetWorkerId() != "":
		worker = req.GetWorkerId()
		filter = &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_WorkerId{WorkerId: worker}}
		queries = []string{
			placementCandidates("", "sha256(o.worker_id) = $4 AND o.worker_id = $5"),
			placementCandidates("JOIN transfers t ON t.object_id = o.id",
				"t.is_current AND t.phase IN (1, 2) AND sha256(t.target_worker) = $4 AND t.target_worker = $5"),
			placementCandidates("JOIN transfers t ON t.object_id = o.id",
				"t.is_current AND t.phase IN (1, 2) AND t.source_worker IS NOT NULL AND sha256(t.source_worker) = $4 AND t.source_worker = $5"),
		}
	default:
		return "", nil, 0, ErrPlacementCursor
	}

	after := []byte{}
	if token := req.GetPageToken(); len(token) != 0 {
		var cursor pb.ListPlacementsRequest
		if err := proto.Unmarshal(token, &cursor); err != nil ||
			cursor.PageSize != 0 || len(cursor.PageToken) == 0 || !utf8.Valid(cursor.PageToken) {
			return "", nil, 0, ErrPlacementCursor
		}
		after, cursor.PageToken = cursor.PageToken, nil
		if !proto.Equal(filter, &cursor) {
			return "", nil, 0, ErrPlacementCursor
		}
	}
	limit := min(int(req.GetPageSize()), MaxPlacementBatch)
	if limit == 0 {
		limit = MaxPlacementBatch
	}
	args := []any{after[:min(len(after), placementPrefix)], after, limit + 1}
	if worker != "" {
		hash := sha256.Sum256([]byte(worker))
		args = append(args, hash[:], []byte(worker))
	}

	query := "WITH candidates AS (" + strings.Join(queries, " UNION ") + `
		), page AS (
		    SELECT id, object_id, prefix FROM candidates ORDER BY prefix, object_id LIMIT $3
		)
		SELECT p.object_id, o.worker_id, o.epoch::text, o.lease_until,
		       r.token, r.operation, r.worker_id, r.epoch::text,
		       t.transition_id, t.phase, t.source_worker, t.source_epoch::text, t.source_until,
		       t.target_worker, t.target_epoch::text, t.target_until
		FROM page p JOIN objects o ON o.id = p.id
		LEFT JOIN reservations r ON r.object_id = p.id AND r.state = 'pending'
		LEFT JOIN transfers t ON t.object_id = p.id AND t.is_current AND t.phase IN (1, 2)
		ORDER BY p.prefix, p.object_id`
	return query, args, limit, nil
}

func placementCandidates(join, condition string) string {
	// Each indexed arm returns at most one page plus lookahead. Deduplicating
	// the arms cannot remove any matching object in the first page.
	return `(SELECT o.id, o.object_id, substring(o.object_id, 1, 256) AS prefix
		FROM objects o ` + join + `
		WHERE o.lease_until IS NOT NULL AND substring(o.object_id, 1, 256) >= $1 AND
		    (substring(o.object_id, 1, 256), o.object_id) > ($1::bytea, $2::bytea)
		    AND (` + condition + `)
		ORDER BY prefix, o.object_id LIMIT $3)`
}

func ListPlacements(ctx context.Context, db *pgxpool.Pool, req *pb.ListPlacementsRequest) (*pb.ListPlacementsResponse, error) {
	query, args, limit, err := placementPage(req)
	if err != nil {
		return nil, err
	}
	filter := &pb.ListPlacementsRequest{Filter: req.Filter}
	reply := &pb.ListPlacementsResponse{}
	err = beginStorageTx(ctx, db, pgx.TxOptions{}, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()

		// The single statement sees both the candidate IDs and their contents at
		// one MVCC snapshot. It needs no row lock against renewals or execution.

		var lastToken []byte
		size := 0
		for rows.Next() {
			if len(reply.Placements) == limit {
				reply.NextPageToken = lastToken
				break
			}
			id, entry, err := scanPlacement(rows)
			if err != nil {
				return err
			}
			filter.PageToken = id
			token, err := proto.Marshal(filter)
			if err != nil {
				return ErrPlacementIntegrity
			}
			nextSize := size + protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(entry))
			if nextSize+protowire.SizeTag(2)+protowire.SizeBytes(len(token)) > MaxRPCBytes {
				if len(reply.Placements) == 0 {
					return ErrPlacementFrame
				}
				reply.NextPageToken = lastToken
				break
			}
			reply.Placements = append(reply.Placements, entry)
			size, lastToken = nextSize, token
		}
		if err := rows.Err(); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return reply, nil
}

type placementRow interface {
	Scan(...any) error
}

func scanPlacement(row placementRow) ([]byte, *pb.PlacementEntry, error) {
	var id, worker, token, operation, reservedWorker, transition, source, target []byte
	var epoch string
	var reservedEpoch, sourceEpoch, targetEpoch *string
	var until, sourceUntil, targetUntil *time.Time
	var phase *int16
	if err := row.Scan(&id, &worker, &epoch, &until, &token, &operation, &reservedWorker, &reservedEpoch,
		&transition, &phase, &source, &sourceEpoch, &sourceUntil, &target, &targetEpoch, &targetUntil); err != nil {
		return nil, nil, err
	}
	lease, err := decodeLease(string(id), string(worker), epoch, until)
	if err != nil {
		return nil, nil, err
	}
	entry := &pb.PlacementEntry{}
	switch {
	case token != nil:
		op := &pb.CreateOperation{}
		if reservedEpoch == nil || *reservedEpoch != epoch || !bytes.Equal(worker, reservedWorker) ||
			proto.Unmarshal(operation, op) != nil || op.ObjectId != string(id) {
			return nil, nil, ErrPlacementIntegrity
		}
		entry.Assignment = &pb.PlacementEntry_Reservation{Reservation: &pb.CreateReservation{
			Operation: op, ReservationToken: token, Lease: lease,
		}}
	case phase != nil:
		move, err := decodeTransfer(string(id), string(transition), string(target), *phase,
			string(source), sourceEpoch, sourceUntil, targetEpoch, targetUntil)
		if err != nil {
			return nil, nil, err
		}
		entry.Assignment = &pb.PlacementEntry_Transfer{Transfer: move}
	default:
		entry.Assignment = &pb.PlacementEntry_Assigned{Assigned: lease}
	}
	return id, entry, nil
}
