package database

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrUnconfirmed = errors.New("storage durability could not be confirmed")

type primaryKey struct{}

type primarySession struct {
	pool   *pgxpool.Pool
	verify func(context.Context, *pgx.Conn) error
}

func trackWarnings(config *pgxpool.Config) {
	config.ConnConfig.OnNotice = func(conn *pgconn.PgConn, notice *pgconn.Notice) {
		if notice.SeverityUnlocalized == "WARNING" || notice.Severity == "WARNING" {
			conn.CustomData()["duro.warning"] = true
		}
	}
	config.ConnConfig.RuntimeParams["client_min_messages"] = "warning"
}

func beginStorageTx(ctx context.Context, db *pgxpool.Pool, options pgx.TxOptions, work func(pgx.Tx) error) error {
	synchronousWork := func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
			return err
		}
		return work(tx)
	}
	primary, _ := ctx.Value(primaryKey{}).(*primarySession)
	if primary == nil {
		return pgx.BeginTxFunc(ctx, db, options, synchronousWork)
	}
	session, err := primary.pool.Acquire(ctx)
	if err != nil {
		return ErrUnconfirmed
	}
	conn := session.Conn()
	reusable := false
	defer func() {
		if reusable {
			session.Release()
			return
		}
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = session.Hijack().Close(closeCtx)
	}()

	delete(conn.PgConn().CustomData(), "duro.warning")
	if err := primary.verify(ctx, conn); err != nil {
		return ErrUnconfirmed
	}

	// Finish the operation transaction before confirming its observations.
	// Keep the acquired connection across both transactions.
	opErr := pgx.BeginTxFunc(ctx, conn, options, synchronousWork)
	if ctx.Err() != nil || conn.PgConn().CustomData()["duro.warning"] != nil {
		return ErrUnconfirmed
	}
	if opErr != nil && !confirmableOutcome(opErr) {
		return ErrUnconfirmed
	}

	if err := confirmWAL(ctx, conn); err != nil {
		return ErrUnconfirmed
	}
	if err := primary.verify(ctx, conn); err != nil {
		return ErrUnconfirmed
	}
	reusable = true
	return opErr
}

func confirmableOutcome(err error) bool {
	for _, outcome := range []error{
		ErrPackageConflict, ErrPackageNotFound, ErrStaleController, ErrStaleOwner, ErrCreatePending,
		ErrObjectExists, ErrRequestConflict, ErrEpochExhausted, ErrObjectNotFound,
		ErrKVLimit, ErrRevisionExhausted, ErrPlacementUnavailable, ErrCommitUnresolved, ErrPlacementFrame,
	} {
		if errors.Is(err, outcome) {
			return true
		}
	}
	return false
}

var nextMarker atomic.Uint32

func confirmWAL(ctx context.Context, conn *pgx.Conn) error {
	err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error { return writeSyncMarker(ctx, tx) })
	if err != nil || ctx.Err() != nil || conn.PgConn().CustomData()["duro.warning"] != nil {
		return ErrUnconfirmed
	}
	return nil
}

func writeSyncMarker(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
		return err
	}
	const updateMarker = `UPDATE sync_markers SET value = NOT value WHERE slot = $1`
	result, err := tx.Exec(ctx, updateMarker, int16(nextMarker.Add(1)%64))
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return ErrUnconfirmed
	}
	return nil
}
