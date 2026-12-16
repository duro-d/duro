package database

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var initialSchema string

//go:embed reservations.sql
var reservationSchema string

//go:embed initial_revision.sql
var initialRevisionSchema string

//go:embed transfers.sql
var transferSchema string

//go:embed placement_indexes.sql
var placementIndexSchema string

//go:embed sync_markers.sql
var syncMarkerSchema string

var migrations = [...]string{initialSchema, reservationSchema, initialRevisionSchema, transferSchema, placementIndexSchema, syncMarkerSchema}

func Check(ctx context.Context, db *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		var version int
		if err := tx.QueryRow(ctx, "SELECT version FROM duro_storage_schema WHERE singleton").Scan(&version); err != nil {
			return err
		}
		if version != len(migrations) {
			return fmt.Errorf("storage schema version %d required, found %d", len(migrations), version)
		}
		return writeSyncMarker(ctx, tx)
	})
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return beginStorageTx(ctx, db, pgx.TxOptions{}, func(tx pgx.Tx) error {
		// Serialize schema setup across all Storage processes using this database.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(4478296455049956369)"); err != nil {
			return err
		}

		const versionTable = `CREATE TABLE IF NOT EXISTS duro_storage_schema (
			singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
			version integer NOT NULL CHECK (version > 0)
		)`
		if _, err := tx.Exec(ctx, versionTable); err != nil {
			return err
		}

		var version int
		err := tx.QueryRow(ctx, "SELECT version FROM duro_storage_schema WHERE singleton").Scan(&version)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if version > len(migrations) {
			return fmt.Errorf("cannot migrate storage schema version %d", version)
		}
		for next := version; next < len(migrations); next++ {
			if _, err := tx.Exec(ctx, migrations[next], pgx.QueryExecModeSimpleProtocol); err != nil {
				return fmt.Errorf("storage migration %d: %w", next+1, err)
			}
			const saveVersion = `INSERT INTO duro_storage_schema (version) VALUES ($1)
				ON CONFLICT (singleton) DO UPDATE SET version = EXCLUDED.version`
			if _, err := tx.Exec(ctx, saveVersion, next+1); err != nil {
				return err
			}
		}
		return nil
	})
}
