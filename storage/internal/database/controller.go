package database

import (
	"context"
	"errors"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrStaleController = errors.New("controller term is stale")

func RegisterControllerTerm(ctx context.Context, db *pgxpool.Pool, term uint64) error {
	if term == 0 {
		return ErrStaleController
	}
	return pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var current string
		if err := tx.QueryRow(ctx, "SELECT controller_term::text FROM controller WHERE singleton FOR UPDATE").Scan(&current); err != nil {
			return err
		}
		registered, err := strconv.ParseUint(current, 10, 64)
		if err != nil {
			return err
		}
		switch {
		case term < registered:
			return ErrStaleController
		case term == registered:
			return nil
		}
		_, err = tx.Exec(ctx, "UPDATE controller SET controller_term = $1::text::numeric WHERE singleton", strconv.FormatUint(term, 10))
		return err
	})
}

// Authorized commands hold the shared lock until their transaction completes.
func checkControllerTerm(ctx context.Context, tx pgx.Tx, term uint64) error {
	var current string
	if err := tx.QueryRow(ctx, "SELECT controller_term::text FROM controller WHERE singleton FOR SHARE").Scan(&current); err != nil {
		return err
	}
	if term == 0 || current != strconv.FormatUint(term, 10) {
		return ErrStaleController
	}
	return nil
}
