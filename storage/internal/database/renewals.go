package database

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	MaxPlacementBatch = 128
	MaxRPCBytes       = 4 << 20
)

var ErrPlacementFrame = errors.New("placement response exceeds frame limit")

func RenewLeases(ctx context.Context, db *pgxpool.Pool, req *pb.RenewLeasesRequest) (*pb.RenewLeasesResponse, error) {
	reply := &pb.RenewLeasesResponse{Results: make([]*pb.LeaseRenewalResult, 0, len(req.Renewals))}
	var indexes []int32
	var hashes, ids, workers [][]byte
	var epochs []string
	var deadlines []time.Time
	for i, entry := range req.Renewals {
		owner := entry.GetOwner()
		reply.Results = append(reply.Results, &pb.LeaseRenewalResult{
			RequestedOwner: owner, Outcome: &pb.LeaseRenewalResult_Rejected{Rejected: &emptypb.Empty{}},
		})
		expected := entry.GetExpectedLeaseUntil()
		if owner.GetObjectId() == "" || owner.GetWorkerId() == "" || owner.GetEpoch() == 0 ||
			expected == nil || !expected.IsValid() {
			continue
		}
		indexes = append(indexes, int32(i))
		key := sha256.Sum256([]byte(owner.ObjectId))
		hashes = append(hashes, key[:])
		ids, workers = append(ids, []byte(owner.ObjectId)), append(workers, []byte(owner.WorkerId))
		epochs = append(epochs, strconv.FormatUint(owner.Epoch, 10))
		deadline := expected.AsTime()
		// PostgreSQL timestamps have microsecond precision. A finer timestamp
		// can never equal an observed lease, so treat it as an unmatched deadline.
		if deadline.Nanosecond()%1000 != 0 {
			deadline = time.Time{}
		}
		deadlines = append(deadlines, deadline)
	}

	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
			return err
		}
		if err := checkControllerTerm(ctx, tx, req.ControllerTerm); err != nil {
			return err
		}
		if len(indexes) == 0 {
			return nil
		}
		// All batches take the object locks in the same immutable internal order.
		// A separate statement sees placement changes committed by a lock holder.
		_, err := tx.Exec(ctx, `
			SELECT id FROM objects WHERE identity_hash = ANY($1::bytea[]) ORDER BY id FOR UPDATE`, hashes)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			WITH offered AS (
			    SELECT * FROM unnest($1::integer[], $2::bytea[], $3::bytea[], $4::bytea[],
			                        $5::text[], $6::timestamptz[])
			        AS r(idx, identity_hash, object_id, worker_id, epoch, expected)
			), matched AS MATERIALIZED (
			    SELECT r.idx, r.expected, o.id, o.lease_until, r.object_id = o.object_id AS same_id,
			        o.published AND o.worker_id = r.worker_id AND o.epoch = r.epoch::numeric
			        AND o.lease_until > statement_timestamp() AND NOT EXISTS (
			            SELECT 1 FROM transfers t WHERE t.object_id = o.id AND t.is_current AND t.phase IN (1, 2)
			        ) AS eligible
			    FROM offered r JOIN objects o USING (identity_hash)
			), renewed AS (
			    UPDATE objects o SET lease_until = greatest(o.lease_until, statement_timestamp() + interval '9 seconds')
			    WHERE o.id IN (SELECT id FROM matched WHERE same_id AND eligible AND expected = lease_until)
			    RETURNING o.id, o.lease_until
			)
			SELECT m.idx, m.same_id, CASE WHEN m.eligible THEN coalesce(r.lease_until, m.lease_until) END
			FROM matched m LEFT JOIN renewed r USING (id)`, indexes, hashes, ids, workers, epochs, deadlines)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var index int32
			var sameID bool
			var until *time.Time
			if err := rows.Scan(&index, &sameID, &until); err != nil {
				return err
			}
			if !sameID {
				return ErrPlacementIntegrity
			}
			if until != nil {
				owner := reply.Results[index].RequestedOwner
				reply.Results[index].Outcome = &pb.LeaseRenewalResult_Current{
					Current: ownerLease(owner.ObjectId, owner.WorkerId, owner.Epoch, *until),
				}
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if proto.Size(reply) > MaxRPCBytes {
			return ErrPlacementFrame
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return reply, nil
}
