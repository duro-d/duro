package main

import (
	"context"
	"fmt"
	"net"
	"os"

	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestResolveCommitValidation(t *testing.T) {
	s := &storageRPC{}
	owner := &pb.Owner{ObjectId: "quota", WorkerId: "worker", Epoch: 1}
	req := &pb.ResolveCommitRequest{Owner: owner, Operation: invoke(owner, "pay", "debit", "1")}
	_, err := s.ResolveCommit(context.Background(), req)
	requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	req.ExpectedRevision = 1
	req.Operation.GetInvoke().ObjectId = "other"
	_, err = s.ResolveCommit(context.Background(), req)
	requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
}

type commitPause struct {
	entered     chan struct{}
	release     chan struct{}
	afterCommit bool
}

type commitCall struct {
	reply *pb.CommitExecutionResponse
	err   error
}

// Interceptors pause only test servers. The production binary has no fault switch.
func startResolveTestServer(t *testing.T, pool *pgxpool.Pool, interceptor grpc.UnaryServerInterceptor) *grpc.ClientConn {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.UnaryInterceptor(interceptor))
	service := &storageRPC{db: pool}
	pb.RegisterExecutionStateServiceServer(server, service)
	pb.RegisterPlacementServiceServer(server, service)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func openResolveDatabase(t *testing.T, ctx context.Context, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func newResolveFixture(t *testing.T) (*executionFixture, func(*pb.CommitExecutionRequest, bool) (*commitPause, <-chan commitCall)) {
	t.Helper()
	dsn := os.Getenv("DURO_STORAGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set DURO_STORAGE_TEST_DATABASE_URL to an isolated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	first := openResolveDatabase(t, ctx, dsn)
	second := openResolveDatabase(t, ctx, dsn)
	if err := database.Migrate(ctx, first); err != nil {
		t.Fatal(err)
	}

	pauses := make(chan *commitPause, 1)
	writer := startResolveTestServer(t, first, func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod != pb.ExecutionStateService_CommitExecution_FullMethodName {
			return handler(ctx, req)
		}
		var pause *commitPause
		select {
		case pause = <-pauses:
		default:
			return handler(ctx, req)
		}
		var result any
		if pause.afterCommit {
			var err error
			result, err = handler(ctx, req)
			if err != nil {
				return nil, err
			}
		}
		close(pause.entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-pause.release:
		}
		if pause.afterCommit {
			return result, nil
		}
		return handler(ctx, req)
	})
	reader := startResolveTestServer(t, second, nil)
	f := &executionFixture{
		ctx: ctx, placement: pb.NewPlacementServiceClient(writer), peerPlacement: pb.NewPlacementServiceClient(reader),
		execution: pb.NewExecutionStateServiceClient(writer), peerExecution: pb.NewExecutionStateServiceClient(reader),
	}
	now := time.Now().UnixNano()
	f.term, f.prefix = uint64(now)+1<<63, fmt.Sprintf("resolve-%d", now)
	if _, err := f.placement.RegisterControllerTerm(ctx, &pb.RegisterControllerTermRequest{ControllerTerm: f.term}); err != nil {
		t.Fatal(err)
	}
	pkg := newPackage("ResolveQuota", "v1", "export {}", "debit")
	reg, err := f.placement.RegisterType(ctx, &pb.RegisterTypeRequest{Code: pkg})
	if err != nil {
		t.Fatal(err)
	}
	f.code = reg.Code

	pauseCommit := func(req *pb.CommitExecutionRequest, after bool) (*commitPause, <-chan commitCall) {
		t.Helper()
		pause := &commitPause{entered: make(chan struct{}), release: make(chan struct{}), afterCommit: after}
		pauses <- pause
		callCtx, cancelCall := context.WithCancel(ctx)
		t.Cleanup(cancelCall)
		response := make(chan commitCall, 1)
		go func() {
			reply, err := f.execution.CommitExecution(callCtx, req)
			response <- commitCall{reply, err}
		}()
		select {
		case <-pause.entered:
		case result := <-response:
			t.Fatalf("commit returned before pause: %v", result.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if after {
			// Throw away the reply after the commit is already visible to the peer.
			cancelCall()
		}
		return pause, response
	}
	return f, pauseCommit
}

func resolutionFor(call *pb.CommitExecutionRequest) *pb.ResolveCommitRequest {
	return &pb.ResolveCommitRequest{Owner: call.Owner, Operation: call.Operation, ExpectedRevision: call.ExpectedRevision}
}

func requireAbsent(t *testing.T, f *executionFixture, req *pb.ResolveCommitRequest) {
	t.Helper()
	reply, err := f.peerExecution.ResolveCommit(f.ctx, req)
	if err != nil || reply.GetResolution().GetAbsent() == nil {
		t.Fatalf("resolve absence: %v, %v", reply, err)
	}
}

func snapshotAfterResolve(t *testing.T, f *executionFixture, owner *pb.Owner, revision uint64) *pb.ExecutionSnapshot {
	t.Helper()
	reply, err := f.peerExecution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: owner})
	snapshot := reply.GetSnapshot()
	if err != nil || snapshot.GetRevision() != revision {
		t.Fatalf("snapshot at revision %d: %v, %v", revision, snapshot, err)
	}
	return snapshot
}

func TestResolveCommitAfterLostReply(t *testing.T) {
	f, pauseCommit := newResolveFixture(t)
	_, init := f.init(t, "lost-reply")
	init.Changes = []*pb.KeyChange{put("balance", "10")}
	f.commit(t, init, 2)
	pay := &pb.CommitExecutionRequest{Owner: init.Owner, Code: f.code, ExpectedRevision: 2,
		Operation: invoke(init.Owner, "pay", "debit", "3"), Changes: []*pb.KeyChange{put("balance", "7")}, Outcome: success(" 7 ")}
	_, lost := pauseCommit(pay, true)
	if result := <-lost; status.Code(result.err) != codes.Canceled {
		t.Fatalf("expected a lost reply, got %v, %v", result.reply, result.err)
	}
	req := resolutionFor(pay)
	for i := 0; i < 2; i++ {
		result, err := f.peerExecution.ResolveCommit(f.ctx, req)
		if err != nil || !proto.Equal(result.GetResolution().GetCompleted(), pay.Outcome) {
			t.Fatalf("completed receipt: %v, %v", result, err)
		}
	}
	snapshot := snapshotAfterResolve(t, f, pay.Owner, 3)
	if string(snapshot.GetData().GetKv()["balance"].GetUtf8()) != "7" {
		t.Fatal("commit was not preserved")
	}

	conflict := proto.CloneOf(req)
	conflict.Operation.GetInvoke().Argument = asJSON("4")
	requireAbsent(t, f, conflict)
	snapshotAfterResolve(t, f, pay.Owner, 3)
}

func TestResolveCommitFencesPendingWrite(t *testing.T) {
	f, pauseCommit := newResolveFixture(t)
	for _, creating := range []bool{false, true} {
		name := "invoke"
		if creating {
			name = "init"
		}
		t.Run(name, func(t *testing.T) {
			_, commit := f.init(t, name)
			if !creating {
				commit.Changes = []*pb.KeyChange{put("balance", "10")}
				f.commit(t, commit, 2)
				commit = &pb.CommitExecutionRequest{Owner: commit.Owner, Code: f.code, ExpectedRevision: 2,
					Operation: invoke(commit.Owner, "pay", "debit", "3"), Changes: []*pb.KeyChange{put("balance", "7")}, Outcome: success("7")}
			} else {
				commit.Changes = []*pb.KeyChange{put("balance", "7")}
			}
			req := resolutionFor(commit)
			pause, late := pauseCommit(commit, false)
			requireAbsent(t, f, req)
			requireAbsent(t, f, req)

			next := commit.ExpectedRevision + 1
			snapshot := snapshotAfterResolve(t, f, commit.Owner, next)
			balance := string(snapshot.GetData().GetKv()["balance"].GetUtf8())
			if (creating && (balance != "" || !snapshot.Reserved)) || (!creating && balance != "10") {
				t.Fatal("resolution changed KV or init reservation")
			}
			close(pause.release)
			requireRPCError(t, (<-late).err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
			lookup, err := f.placement.LookupOperation(f.ctx, commit.Operation)
			if err != nil || lookup.GetAbsent() == nil {
				t.Fatalf("late write left a receipt: %v, %v", lookup, err)
			}

			fresh := proto.CloneOf(commit)
			fresh.ExpectedRevision = next
			f.commit(t, fresh, next+1)
			result, err := f.peerExecution.ResolveCommit(f.ctx, req)
			if err != nil || !proto.Equal(result.GetResolution().GetCompleted(), fresh.Outcome) {
				t.Fatalf("fresh attempt receipt: %v, %v", result, err)
			}
			snapshotAfterResolve(t, f, commit.Owner, next+1)
		})
	}
}

func TestResolveCommitUnprovenAndRevoked(t *testing.T) {
	f, _ := newResolveFixture(t)
	reserve, init := f.init(t, "revoked")
	req := resolutionFor(init)
	later := proto.CloneOf(req)
	later.ExpectedRevision++
	_, err := f.peerExecution.ResolveCommit(f.ctx, later)
	requireRPCError(t, err, codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
	later = proto.CloneOf(req)
	later.Owner.Epoch++
	_, err = f.peerExecution.ResolveCommit(f.ctx, later)
	requireRPCError(t, err, codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
	missing := proto.CloneOf(req)
	missing.Owner.ObjectId += "-missing"
	missing.Operation.GetCreate().ObjectId = missing.Owner.ObjectId
	_, err = f.peerExecution.ResolveCommit(f.ctx, missing)
	requireRPCError(t, err, codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)

	abandon := &pb.AbandonCreateRequest{ControllerTerm: f.term, Owner: init.Owner,
		RequestId: reserve.Operation.RequestId, ReservationToken: reserve.ReservationToken}
	if _, err := f.placement.AbandonCreate(f.ctx, abandon); err != nil {
		t.Fatal(err)
	}
	reserve.ReservationToken = []byte(f.prefix + "-fresh")
	replacement, err := f.placement.ReserveCreate(f.ctx, reserve)
	if err != nil {
		t.Fatal(err)
	}
	newOwner := replacement.GetReservation().GetLease().GetOwner()
	requireAbsent(t, f, req)
	requireAbsent(t, f, req)
	snapshotAfterResolve(t, f, newOwner, 1)
}
