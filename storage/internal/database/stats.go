package database

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Stats struct {
	ExpiredLeases int64
	WALBytes      int64
	ReceiptBytes  int64
}

func ReadStats(ctx context.Context, db *pgxpool.Pool) (Stats, error) {
	if session, ok := ctx.Value(primaryKey{}).(*primarySession); ok {
		db = session.pool
	}
	const query = `SELECT
		(SELECT count(*) FROM objects WHERE lease_until <= statement_timestamp()),
		wal_bytes::bigint,
		pg_total_relation_size('receipts')
		FROM pg_stat_wal`
	var stats Stats
	err := db.QueryRow(ctx, query).Scan(&stats.ExpiredLeases, &stats.WALBytes, &stats.ReceiptBytes)
	return stats, err
}
