package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestRouteMissesCannotConsumeRenewalCapacity(t *testing.T) {
	a := newAdmission(newStorageMetrics())
	for len(a.ordinary) < cap(a.ordinary) {
		a.ordinary <- struct{}{}
	}
	call := func(method string) error {
		_, err := a.intercept(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: method},
			func(context.Context, any) (any, error) { return nil, nil })
		return err
	}
	requireRPCError(t, call(pb.PlacementService_GetOwner_FullMethodName), codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_OVERLOADED)
	for _, method := range []string{
		pb.PlacementService_ListPlacements_FullMethodName,
		pb.PlacementService_RenewLeases_FullMethodName,
		pb.ExecutionStateService_ResolveCommit_FullMethodName,
	} {
		if err := call(method); err != nil {
			t.Fatalf("%s blocked by ordinary traffic: %v", method, err)
		}
	}
}

func TestResolveCommitUnderOverload(t *testing.T) {
	dsn := os.Getenv("DURO_STORAGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set DURO_STORAGE_TEST_DATABASE_URL to an isolated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	metrics := newStorageMetrics()
	config.ConnConfig.Tracer = metrics
	ordinary, reserved, err := database.NewPools(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer ordinary.Close()
	defer reserved.Close()
	if err := database.Migrate(ctx, reserved); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := newStorageServer(ordinary, reserved, nil, health.NewServer(), metrics)
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	placement := pb.NewPlacementServiceClient(conn)
	execution := pb.NewExecutionStateServiceClient(conn)
	now := time.Now().UnixNano()
	f := &executionFixture{ctx: ctx, placement: placement, execution: execution, peerExecution: execution,
		term: uint64(now) + 1<<63, prefix: fmt.Sprintf("admission-%d", now)}
	if _, err := placement.RegisterControllerTerm(ctx, &pb.RegisterControllerTermRequest{ControllerTerm: f.term}); err != nil {
		t.Fatal(err)
	}
	reg, err := placement.RegisterType(ctx, &pb.RegisterTypeRequest{Code: newPackage("Admission", "v1", "export {}")})
	if err != nil {
		t.Fatal(err)
	}
	f.code = reg.Code
	_, init := f.init(t, "object")
	f.commit(t, init, 2)

	request := &pb.ReadObjectRequest{ObjectId: init.Owner.ObjectId}
	padding := database.MaxRPCBytes - proto.Size(request) - 5
	unknown := protowire.AppendTag(nil, 15, protowire.BytesType)
	request.ProtoReflect().SetUnknown(protowire.AppendBytes(unknown, make([]byte, padding)))
	if proto.Size(request) != database.MaxRPCBytes {
		t.Fatalf("frame size: %d", proto.Size(request))
	}
	if _, err := placement.ReadObject(ctx, request); err != nil {
		t.Fatalf("exactly 4 MiB: %v", err)
	}
	request.ProtoReflect().SetUnknown(protowire.AppendBytes(unknown[:1], make([]byte, padding+1)))
	if _, err := placement.ReadObject(ctx, request); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("one byte over 4 MiB: %v", err)
	}

	// Hold all ordinary connections. Start 33 RPCs, so at least one must
	// return OVERLOADED while every accepted RPC is waiting for its connection.
	for i := 0; i < int(ordinary.Config().MaxConns); i++ {
		conn, err := ordinary.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
	}
	work, stop := context.WithCancel(ctx)
	defer stop()
	responses := make(chan error, 33)
	for i := range cap(responses) {
		go func() {
			if i%2 == 0 {
				_, err := placement.GetOwner(work, &pb.GetOwnerRequest{ObjectId: init.Owner.ObjectId})
				responses <- err
				return
			}
			_, err := placement.ReadObject(work, &pb.ReadObjectRequest{ObjectId: init.Owner.ObjectId})
			responses <- err
		}()
	}
	select {
	case err := <-responses:
		requireRPCError(t, err, codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_OVERLOADED)
	case <-ctx.Done():
		t.Fatal("ordinary overload did not return an immediate rejection")
	}
	resolveCtx, stopResolve := context.WithTimeout(ctx, 2*time.Second)
	defer stopResolve()
	result, err := execution.ResolveCommit(resolveCtx, resolutionFor(init))
	if err != nil || !proto.Equal(result.GetResolution().GetCompleted(), init.Outcome) {
		t.Fatalf("resolve while ordinary pool is full: %v, %v", result, err)
	}
	if err := database.Check(resolveCtx, reserved); err != nil {
		t.Fatalf("readiness while ordinary pool is full: %v", err)
	}
	recorder := httptest.NewRecorder()
	diagnosticsHandler(health.NewServer(), metrics).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	scrape := recorder.Body.String()
	for _, metric := range []string{
		`duro_storage_admission_rejected_total{class="ordinary"} 1`,
		`duro_storage_rpc_duration_seconds_count{method="ResolveCommit",outcome="OK"} 1`,
		`duro_storage_sql_duration_seconds_count{kind="commit",result="ok"}`,
		`duro_storage_pool_acquire_duration_seconds_count{result="ok"}`,
	} {
		if !strings.Contains(scrape, metric) {
			t.Errorf("missing metric %s", metric)
		}
	}
	if strings.Contains(scrape, init.Owner.ObjectId) {
		t.Error("object ID was exported in metrics")
	}
	stop()
	for range cap(responses) - 1 {
		if err := <-responses; status.Code(err) != codes.Canceled {
			t.Fatalf("queued request: %v", err)
		}
	}
}
