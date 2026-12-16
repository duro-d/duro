package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type storageRPC struct {
	pb.UnimplementedPlacementServiceServer
	pb.UnimplementedExecutionStateServiceServer
	db       *pgxpool.Pool
	reserved *pgxpool.Pool
}

func (s *storageRPC) reservePool() *pgxpool.Pool {
	if s.reserved != nil {
		return s.reserved
	}
	return s.db
}

func run(ctx context.Context, address, httpAddress, dsn string, primary *database.PrimaryManager) error {
	if dsn == "" {
		return errors.New("DURO_STORAGE_DATABASE_URL is required")
	}
	metrics := newStorageMetrics()
	var db, reserved *pgxpool.Pool
	if primary != nil {
		primary.SetTracer(metrics)
		primary.SetProbeObserver(metrics.observeProbe)
	} else {
		config, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			return errors.New("invalid storage database configuration")
		}
		config.ConnConfig.Tracer = metrics
		db, reserved, err = database.NewPools(ctx, config)
		if err != nil {
			return errors.New("invalid storage database configuration")
		}
		defer db.Close()
		defer reserved.Close()
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()

	httpListener, err := net.Listen("tcp", httpAddress)
	if err != nil {
		return fmt.Errorf("listen for storage diagnostics: %w", err)
	}
	defer httpListener.Close()

	readiness := health.NewServer()
	setReady(readiness, false)
	server := newStorageServer(db, reserved, primary, readiness, metrics)
	defer server.Stop()
	diagnostics := &http.Server{Handler: diagnosticsHandler(readiness, metrics), ReadHeaderTimeout: 2 * time.Second, IdleTimeout: 30 * time.Second}
	defer diagnostics.Close()

	check := func(ctx context.Context) error { return database.Check(ctx, reserved) }
	stats := func(ctx context.Context) (database.Stats, error) { return database.ReadStats(ctx, reserved) }
	if primary != nil {
		check, stats = primary.Check, primary.ReadStats
	}
	probeCtx, cancelProbe := context.WithCancel(ctx)
	probeDone, statsDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(probeDone)
		probeDatabase(probeCtx, check, readiness, metrics)
	}()
	go func() {
		defer close(statsDone)
		metrics.pollDatabase(probeCtx, stats)
	}()

	serveDone := make(chan error, 2)
	go func() { serveDone <- server.Serve(listener) }()
	go func() { serveDone <- diagnostics.Serve(httpListener) }()
	slog.Info("storage listening", "address", listener.Addr(), "diagnostics", httpListener.Addr())

	select {
	case err = <-serveDone:
	case <-ctx.Done():
	}
	cancelProbe()
	<-probeDone
	<-statsDone
	readiness.Shutdown()
	return err
}

func newStorageServer(db, reserved *pgxpool.Pool, primary *database.PrimaryManager, readiness *health.Server, metrics *storageMetrics) *grpc.Server {
	limit := newAdmission(metrics)
	interceptors := []grpc.UnaryServerInterceptor{metrics.intercept, limit.intercept}
	if primary != nil {
		interceptors = append(interceptors, bindPrimary(primary))
	}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(database.MaxRPCBytes), grpc.MaxSendMsgSize(database.MaxRPCBytes),
		grpc.MaxConcurrentStreams(64), grpc.ChainUnaryInterceptor(interceptors...))
	service := &storageRPC{db: db, reserved: reserved}
	pb.RegisterPlacementServiceServer(server, service)
	pb.RegisterExecutionStateServiceServer(server, service)
	healthpb.RegisterHealthServer(server, readiness)
	return server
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

func probeDatabase(ctx context.Context, check func(context.Context) error, readiness *health.Server, metrics *storageMetrics) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		probe, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
		err := check(probe)
		cancel()
		setReady(readiness, err == nil)
		metric := 0.0
		if err == nil {
			metric = 1
		}
		metrics.ready.Set(metric)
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
	httpAddress := os.Getenv("DURO_STORAGE_HTTP_LISTEN")
	if httpAddress == "" {
		httpAddress = "127.0.0.1:7101"
	}
	logLevel := slog.LevelInfo
	if os.Getenv("DURO_STORAGE_LOG_LEVEL") == "debug" {
		logLevel = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel})))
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
		err = run(ctx, address, httpAddress, dsn, primary)
	}
	if err != nil {
		if *migrateOnly {
			// Connection and SQL errors can contain database connection details.
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				slog.Error("storage migration failed", "sqlstate", pgErr.Code)
			} else {
				slog.Error("storage migration failed")
			}
		} else {
			slog.Error("storage stopped", "error", err)
		}
		os.Exit(1)
	}
}
