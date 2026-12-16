package database

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestStandaloneTransactionForcesSynchronousCommit(t *testing.T) {
	dsn := os.Getenv("DURO_STORAGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set DURO_STORAGE_TEST_DATABASE_URL to an isolated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["synchronous_commit"] = "off"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	var setting string
	if err := pool.QueryRow(ctx, "SHOW synchronous_commit").Scan(&setting); err != nil || setting != "off" {
		t.Fatalf("initial synchronous_commit = %q: %v", setting, err)
	}
	err = beginStorageTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, "SHOW synchronous_commit").Scan(&setting)
	})
	if err != nil || setting != "on" {
		t.Fatalf("transaction synchronous_commit = %q: %v", setting, err)
	}
}

func TestPatroniCanceledVerificationKeepsPoolGeneration(t *testing.T) {
	trial := newLoadTrial(t)
	manager := trial.f.manager
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ordinary, err := manager.Bind(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reserved, err := manager.BindReserved(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ordinarySession := ordinary.Value(primaryKey{}).(*primarySession)
	reservedSession := reserved.Value(primaryKey{}).(*primarySession)
	conn, err := ordinarySession.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	expired, stop := context.WithDeadline(ordinary, time.Now().Add(-time.Second))
	defer stop()
	if err := ordinarySession.verify(expired, conn.Conn()); !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("expired request must remain unconfirmed: %v", err)
	}
	if err := beginStorageTx(reserved, nil, pgx.TxOptions{}, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "SELECT 1")
		return err
	}); err != nil {
		t.Fatalf("previously bound reserved request failed: %v", err)
	}
	if manager.ordinary != ordinarySession.pool || manager.reserved != reservedSession.pool {
		t.Fatal("an expired request replaced the shared pool generation")
	}
}
