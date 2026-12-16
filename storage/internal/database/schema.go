package database

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const schemaVersion = 1

//go:embed schema.sql
var initialSchema string

func Check(ctx context.Context, db *pgxpool.Pool) error {
	var version int
	if err := db.QueryRow(ctx, "SELECT version FROM duro_storage_schema WHERE singleton").Scan(&version); err != nil {
		return err
	}
	if version != schemaVersion {
		return fmt.Errorf("storage schema version %d required, found %d", schemaVersion, version)
	}
	return nil
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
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
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			if _, err := tx.Exec(ctx, initialSchema, pgx.QueryExecModeSimpleProtocol); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, "INSERT INTO duro_storage_schema (version) VALUES ($1)", schemaVersion)
			return err
		case err != nil:
			return err
		case version != schemaVersion:
			return fmt.Errorf("cannot migrate storage schema version %d", version)
		default:
			return nil
		}
	})
}
