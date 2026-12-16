package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type storageRPC struct {
	pb.UnimplementedPlacementServiceServer
	pb.UnimplementedExecutionStateServiceServer
	db *pgxpool.Pool
}

func run(ctx context.Context, address, dsn string, primary *database.PrimaryManager) error {
	if dsn == "" {
		return errors.New("DURO_STORAGE_DATABASE_URL is required")
	}
	var db *pgxpool.Pool
	if primary == nil {
		var err error
		db, err = pgxpool.New(ctx, dsn)
		if err != nil {
			return errors.New("invalid storage database configuration")
		}
		defer db.Close()
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()

	options := []grpc.ServerOption{grpc.MaxRecvMsgSize(database.MaxRPCBytes), grpc.MaxSendMsgSize(database.MaxRPCBytes)}
	if primary != nil {
		options = append(options, grpc.UnaryInterceptor(bindPrimary(primary)))
	}
	server := grpc.NewServer(options...)
	service := &storageRPC{db: db}
	pb.RegisterPlacementServiceServer(server, service)
	pb.RegisterExecutionStateServiceServer(server, service)
	readiness := health.NewServer()
	setReady(readiness, false)
	healthpb.RegisterHealthServer(server, readiness)

	probeCtx, cancelProbe := context.WithCancel(ctx)
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		check := func(ctx context.Context) error { return database.Check(ctx, db) }
		if primary != nil {
			check = primary.Check
		}
		probeDatabase(probeCtx, check, readiness)
	}()

	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	slog.Info("storage listening", "address", listener.Addr())

	select {
	case err = <-serveDone:
	case <-ctx.Done():
		server.Stop()
		<-serveDone
	}
	cancelProbe()
	<-probeDone
	readiness.Shutdown()
	return err
}

func setReady(readiness *health.Server, ready bool) {
	status := healthpb.HealthCheckResponse_NOT_SERVING
	if ready {
		status = healthpb.HealthCheckResponse_SERVING
	}
	for _, service := range []string{"", pb.PlacementService_ServiceDesc.ServiceName, pb.ExecutionStateService_ServiceDesc.ServiceName} {
		readiness.SetServingStatus(service, status)
	}
}

func probeDatabase(ctx context.Context, check func(context.Context) error, readiness *health.Server) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		probe, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
		err := check(probe)
		cancel()
		setReady(readiness, err == nil)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func migrate(ctx context.Context, dsn string, primary *database.PrimaryManager) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if primary != nil {
		return primary.Migrate(ctx)
	}
	if dsn == "" {
		return errors.New("DURO_STORAGE_DATABASE_URL is required")
	}
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return errors.New("invalid storage database configuration")
	}
	defer db.Close()
	return database.Migrate(ctx, db)
}

func main() {
	migrateOnly := flag.Bool("migrate", false, "apply the storage database schema and exit")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	address := os.Getenv("DURO_STORAGE_LISTEN")
	if address == "" {
		address = "127.0.0.1:7100"
	}
	dsn := os.Getenv("DURO_STORAGE_DATABASE_URL")
	var err error
	var primary *database.PrimaryManager
	if nodes := os.Getenv("DURO_STORAGE_PATRONI_NODES"); nodes != "" {
		primary, err = database.NewPrimaryManager(dsn, nodes, os.Getenv("DURO_STORAGE_PATRONI_SYSTEM_ID"))
		if err != nil {
			slog.Error("storage stopped", "error", err)
			os.Exit(1)
		}
		defer primary.Close()
	}
	if *migrateOnly {
		err = migrate(ctx, dsn, primary)
	} else {
		err = run(ctx, address, dsn, primary)
	}
	if err != nil {
		slog.Error("storage stopped", "error", err)
		os.Exit(1)
	}
}
