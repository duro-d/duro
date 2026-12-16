package database

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	ordinaryConnections = 12
	reservedConnections = 4
)

func NewPools(ctx context.Context, config *pgxpool.Config) (ordinary, reserved *pgxpool.Pool, err error) {
	config = config.Copy()
	config.MinConns, config.MinIdleConns = 0, 0
	config.MaxConns = ordinaryConnections
	ordinary, err = pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, nil, err
	}
	config = config.Copy()
	config.MaxConns = reservedConnections
	reserved, err = pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		ordinary.Close()
		return nil, nil, err
	}
	return ordinary, reserved, nil
}
