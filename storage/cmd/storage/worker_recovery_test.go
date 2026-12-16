package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

type recoveryWorker struct {
	id   string
	rpc  pb.WorkerServiceClient
	stop func()
}

func startRecoveryWorker(t *testing.T, binary, state string) recoveryWorker {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = append(os.Environ(), "DURO_STATE=http://"+state, "DURO_ETCD=", "DURO_ADVERTISE=",
		"DURO_LISTEN=127.0.0.1:0", "DURO_METRICS=127.0.0.1:0", "TOKIO_WORKER_THREADS=2")
	output, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan struct{})
	type startup struct {
		Operation string `json:"operation"`
		ID        string `json:"worker_id"`
		GRPC      string `json:"grpc"`
	}
	started := make(chan startup, 1)
	go func() {
		defer close(done)
		lines := bufio.NewScanner(output)
		for lines.Scan() {
			var row startup
			if json.Unmarshal(lines.Bytes(), &row) == nil && row.Operation == "start" {
				started <- row
			}
		}
		_ = cmd.Wait()
	}()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	select {
	case row := <-started:
		conn, err := grpc.NewClient(row.GRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return recoveryWorker{row.ID, pb.NewWorkerServiceClient(conn), stop}
	case <-done:
		t.Fatal("worker exited before startup")
	case <-time.After(5 * time.Second):
		t.Fatal("worker startup timed out")
	}
	return recoveryWorker{}
}

type workerFault struct {
	after   bool
	entered chan struct{}
}

func TestWorkerLossRecoveryOnPostgres(t *testing.T) {
	binary := os.Getenv("DURO_STORAGE_TEST_WORKER")
	dsn := os.Getenv("DURO_STORAGE_TEST_DATABASE_URL")
	if binary == "" || dsn == "" {
		t.Skip("set DURO_STORAGE_TEST_WORKER and DURO_STORAGE_TEST_DATABASE_URL for the isolated process lab")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	ordinary, reserve, err := database.NewPools(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer ordinary.Close()
	defer reserve.Close()
	if err := database.Migrate(ctx, reserve); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	faults := make(chan *workerFault, 1)
	gate := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		call, ok := req.(*pb.CommitExecutionRequest)
		if !ok || call.GetOperation().GetInvoke().GetRequestId() != "fault" {
			return next(ctx, req)
		}
		select {
		case fault := <-faults:
			if fault.after {
				if _, err := next(ctx, req); err != nil {
					return nil, err
				}
			}
			close(fault.entered)
			<-ctx.Done()
			return nil, ctx.Err()
		default:
			return next(ctx, req)
		}
	}
	healthServer := health.NewServer()
	setReady(healthServer, true)
	server := grpc.NewServer(grpc.UnaryInterceptor(gate))
	service := &storageRPC{db: ordinary, reserved: reserve}
	pb.RegisterPlacementServiceServer(server, service)
	pb.RegisterExecutionStateServiceServer(server, service)
	healthpb.RegisterHealthServer(server, healthServer)
	go server.Serve(listener)
	defer server.Stop()

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	place := pb.NewPlacementServiceClient(conn)
	execution := pb.NewExecutionStateServiceClient(conn)
	target := startRecoveryWorker(t, binary, address)
	bundle, err := os.ReadFile("../../../routing/e2e/fixtures/quota.js")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixNano()
	term := uint64(now) + 1<<63
	if _, err := place.RegisterControllerTerm(ctx, &pb.RegisterControllerTermRequest{ControllerTerm: term}); err != nil {
		t.Fatal(err)
	}
	if _, err := place.RegisterType(ctx, &pb.RegisterTypeRequest{Code: newPackage("RecoveryQuota", "v1", string(bundle), "spend", "getRemaining")}); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		t.Run(fmt.Sprintf("case-%02d", i), func(t *testing.T) {
			runWorkerFault(t, ctx, binary, address, term, fmt.Sprintf("worker-recovery-%d-%d", now, i),
				i%2 != 0, faults, target, place, execution, reserve)
		})
	}
}

func runWorkerFault(t *testing.T, parent context.Context, binary, address string, term uint64, id string,
	after bool, faults chan<- *workerFault, target recoveryWorker, place pb.PlacementServiceClient,
	execution pb.ExecutionStateServiceClient, db *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	source := startRecoveryWorker(t, binary, address)
	op := &pb.CreateOperation{ObjectId: id, RequestId: "init", Type: "RecoveryQuota", Version: "v1",
		Input: asJSON(`{"limit":10}`)}
	reserve, err := place.ReserveCreate(ctx, &pb.ReserveCreateRequest{ControllerTerm: term, Operation: op,
		TargetWorkerId: source.id, ReservationToken: []byte(id)})
	if err != nil {
		t.Fatal(err)
	}
	reservation := reserve.GetReservation()
	owner := reservation.GetLease().GetOwner()
	for {
		poll, err := source.rpc.PollWorker(ctx, &pb.PollWorkerRequest{WorkerId: source.id}, grpc.WaitForReady(true))
		if err == nil && poll.GetReady() {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("worker not ready: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if _, err := source.rpc.ActivateObject(ctx, &pb.ActivateObjectRequest{Owner: owner}); err != nil {
		t.Fatal(err)
	}
	created, err := source.rpc.CreateObject(ctx, &pb.CreateObjectRequest{Owner: owner, Operation: op,
		ReservationToken: reservation.GetReservationToken()})
	if err != nil || created.GetOutcome().GetResult() == nil {
		t.Fatalf("create quota: %v, %v", created, err)
	}
	call := invoke(owner, "fault", "spend", `{"amount":3}`)
	fault := &workerFault{after: after, entered: make(chan struct{})}
	faults <- fault
	reply := make(chan error, 1)
	go func() {
		_, err := source.rpc.InvokeObject(ctx, &pb.InvokeObjectRequest{Owner: owner, Operation: call.GetInvoke()})
		reply <- err
	}()
	select {
	case <-fault.entered:
	case err := <-reply:
		t.Fatalf("worker returned before reaching the fault boundary: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	start := time.Now()
	source.stop()
	if err := <-reply; err == nil {
		t.Fatal("the killed worker returned a successful response")
	}
	lookup, err := place.LookupOperation(ctx, call)
	if err != nil || after != proto.Equal(lookup.GetCompleted(), success(`{"remaining":7}`)) ||
		!after && lookup.GetAbsent() == nil {
		t.Fatalf("receipt at fault boundary: %v, %v", lookup, err)
	}

	transition := id + "-move"
	move, err := place.BeginTransfer(ctx, &pb.BeginTransferRequest{ControllerTerm: term,
		ObjectId: id, Source: owner, TargetWorkerId: target.id, TransitionId: transition})
	if err != nil {
		t.Fatal(err)
	}
	wait := time.NewTimer(max(0, time.Until(move.GetTransfer().GetSource().GetLeaseUntil().AsTime())))
	defer wait.Stop()
	select {
	case <-wait.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	fence := &pb.FenceTransferRequest{ControllerTerm: term, Source: owner, TransitionId: transition,
		Authority: &pb.FenceTransferRequest_RequireExpiredLease{RequireExpiredLease: &emptypb.Empty{}}}
	var promoted *pb.FenceTransferResponse
	for {
		promoted, err = place.FenceTransfer(ctx, fence)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("lease did not expire: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	next := promoted.GetTransfer().GetTarget().GetOwner()
	if next.GetEpoch() <= owner.GetEpoch() {
		t.Fatal("recovery did not advance the owner generation")
	}
	if _, err := target.rpc.ActivateObject(ctx, &pb.ActivateObjectRequest{Owner: next, TransitionId: &transition}); err != nil {
		t.Fatal(err)
	}
	if _, err := place.FinishTransfer(ctx, &pb.FinishTransferRequest{ControllerTerm: term, ActivatedOwner: next,
		TransitionId: transition}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		replayed, err := target.rpc.InvokeObject(ctx, &pb.InvokeObjectRequest{Owner: next, Operation: call.GetInvoke()})
		if err != nil || !proto.Equal(replayed.GetOutcome(), success(`{"remaining":7}`)) {
			t.Fatalf("replayed debit: %v, %v", replayed, err)
		}
	}
	recovered := time.Since(start)
	fresh := invoke(next, "fresh", "spend", `{"amount":1}`)
	last, err := target.rpc.InvokeObject(ctx, &pb.InvokeObjectRequest{Owner: next, Operation: fresh.GetInvoke()})
	if err != nil || !proto.Equal(last.GetOutcome(), success(`{"remaining":6}`)) {
		t.Fatalf("confirmed new debit: %v, %v", last, err)
	}
	for _, expected := range []struct {
		op  *pb.LookupOperationRequest
		out *pb.OperationResult
	}{
		{&pb.LookupOperationRequest{Operation: &pb.LookupOperationRequest_Create{Create: op}}, created.Outcome},
		{call, success(`{"remaining":7}`)}, {fresh, success(`{"remaining":6}`)},
	} {
		got, err := place.LookupOperation(ctx, expected.op)
		if err != nil || got.GetCompleted() == nil || !proto.Equal(got.GetCompleted(), expected.out) {
			t.Fatalf("confirmed receipt: %v, %v", got, err)
		}
	}
	snapshot, err := execution.LoadExecution(ctx, &pb.LoadExecutionRequest{Owner: next})
	if err != nil || string(snapshot.GetSnapshot().GetData().GetKv()["remaining"].GetUtf8()) != "6" {
		t.Fatalf("final state: %v, %v", snapshot, err)
	}
	var count int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM receipts r JOIN objects o ON o.id=r.object_id
		WHERE o.object_id=$1`, []byte(id)).Scan(&count); err != nil || count != 3 {
		t.Fatalf("expected exactly 3 persisted receipts, got %d: %v", count, err)
	}
	t.Logf("WORKER_LOSS %s", workerLossRecord(after, recovered, source.id, next, count))
}

func workerLossRecord(after bool, elapsed time.Duration, source string, next *pb.Owner, receipts int) string {
	data, _ := json.Marshal(map[string]any{"after_commit": after, "recovery_ms": elapsed.Milliseconds(),
		"source": source, "target": next.WorkerId, "epoch": next.Epoch, "receipts": receipts, "remaining": 6})
	return string(data)
}
