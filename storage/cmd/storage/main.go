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

func run(ctx context.Context, address, dsn string) error {
	if dsn == "" {
		return errors.New("DURO_STORAGE_DATABASE_URL is required")
	}
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return errors.New("invalid storage database configuration")
	}
	defer db.Close()

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()

	server := grpc.NewServer(grpc.MaxRecvMsgSize(database.MaxRPCBytes), grpc.MaxSendMsgSize(database.MaxRPCBytes))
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
		probeDatabase(probeCtx, db, readiness)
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

func probeDatabase(ctx context.Context, db *pgxpool.Pool, readiness *health.Server) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		probe, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
		err := database.Check(probe, db)
		cancel()
		setReady(readiness, err == nil)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func migrate(ctx context.Context, dsn string) error {
	if dsn == "" {
		return errors.New("DURO_STORAGE_DATABASE_URL is required")
	}
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return errors.New("invalid storage database configuration")
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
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
	if *migrateOnly {
		err = migrate(ctx, dsn)
	} else {
		err = run(ctx, address, dsn)
	}
	if err != nil {
		slog.Error("storage stopped", "error", err)
		os.Exit(1)
	}
}
