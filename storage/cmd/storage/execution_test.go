package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func asJSON(raw string) *pb.JsonValue { return &pb.JsonValue{Utf8: []byte(raw)} }

func success(raw string) *pb.OperationResult {
	return &pb.OperationResult{Outcome: &pb.OperationResult_Result{Result: asJSON(raw)}}
}

func rejection(message string) *pb.OperationResult {
	return &pb.OperationResult{Outcome: &pb.OperationResult_DomainRejection{DomainRejection: message}}
}

func put(key, raw string) *pb.KeyChange { return &pb.KeyChange{Key: key, Value: asJSON(raw)} }

func TestCommitValidation(t *testing.T) {
	for name, tc := range map[string]struct {
		outcome *pb.OperationResult
		changes []*pb.KeyChange
	}{
		"missing result":      {},
		"malformed result":    {success("01"), nil},
		"buffer on rejection": {rejection("declined"), []*pb.KeyChange{put("key", "0")}},
		"duplicates":          {success("0"), []*pb.KeyChange{put("key", "0"), {Key: "key"}}},
		"malformed KV":        {success("0"), []*pb.KeyChange{put("key", "{\"x\":1,\"x\":2}")}},
	} {
		t.Run(name, func(t *testing.T) {
			requireRPCError(t, validateCommitChanges(tc.outcome, tc.changes), codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
		})
	}
}

type executionFixture struct {
	ctx           context.Context
	placement     pb.PlacementServiceClient
	peerPlacement pb.PlacementServiceClient
	execution     pb.ExecutionStateServiceClient
	peerExecution pb.ExecutionStateServiceClient
	term          uint64
	prefix        string
	code          *pb.CodeRef
}

func newExecutionFixture(t *testing.T) *executionFixture {
	t.Helper()
	address, peer := os.Getenv("DURO_STORAGE_TEST_ADDRESS"), os.Getenv("DURO_STORAGE_TEST_PEER_ADDRESS")
	if address == "" || peer == "" {
		t.Skip("set both Storage test addresses for the two-process PostgreSQL test")
	}
	connect := func(target string) *grpc.ClientConn {
		conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	first, second := connect(address), connect(peer)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	now := time.Now().UnixNano()
	f := &executionFixture{
		ctx: ctx, placement: pb.NewPlacementServiceClient(first), peerPlacement: pb.NewPlacementServiceClient(second),
		execution: pb.NewExecutionStateServiceClient(first), peerExecution: pb.NewExecutionStateServiceClient(second),
		term: uint64(now) + 1<<63, prefix: fmt.Sprintf("quota-%d", now),
	}
	if _, err := f.placement.RegisterControllerTerm(ctx, &pb.RegisterControllerTermRequest{ControllerTerm: f.term}, grpc.WaitForReady(true)); err != nil {
		t.Fatal(err)
	}
	pkg := newPackage("Quota", "v1", "export {}", "debit", "read")
	reg, err := f.placement.RegisterType(ctx, &pb.RegisterTypeRequest{Code: pkg})
	if err != nil {
		t.Fatal(err)
	}
	f.code = reg.Code
	return f
}

func (f *executionFixture) init(t *testing.T, name string) (*pb.ReserveCreateRequest, *pb.CommitExecutionRequest) {
	t.Helper()
	id := f.prefix + "-" + name
	req := newCreateRequest(id, []byte(id))
	req.ControllerTerm, req.Operation.Type = f.term, f.code.Type
	reserved, err := f.placement.ReserveCreate(f.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	reservation := reserved.GetReservation()
	op := &pb.LookupOperationRequest{Operation: &pb.LookupOperationRequest_Create{Create: req.Operation}}
	owner := reservation.GetLease().GetOwner()
	snapshot, err := f.peerExecution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: owner})
	s := snapshot.GetSnapshot()
	if err != nil || !s.GetReserved() || s.GetRevision() != 1 || s.GetData() == nil || !proto.Equal(s.GetCode(), f.code) {
		t.Fatalf("reserved snapshot: %v, %v", s, err)
	}
	return req, &pb.CommitExecutionRequest{
		Owner: owner, Code: f.code, ExpectedRevision: s.Revision, Operation: op,
		ReservationToken: reservation.ReservationToken, Outcome: success("null"),
	}
}

func (f *executionFixture) commit(t *testing.T, req *pb.CommitExecutionRequest, revision uint64) *pb.CommitExecutionResponse {
	t.Helper()
	reply, err := f.execution.CommitExecution(f.ctx, req)
	if err != nil || reply.GetAppliedRevision() != revision {
		t.Fatalf("commit revision %d: %v, %v", revision, reply, err)
	}
	return reply
}

func invoke(owner *pb.Owner, id, method, argument string) *pb.LookupOperationRequest {
	return &pb.LookupOperationRequest{Operation: &pb.LookupOperationRequest_Invoke{Invoke: &pb.InvokeOperation{
		ObjectId: owner.ObjectId, RequestId: id, Method: method, Argument: asJSON(argument),
	}}}
}

func TestAtomicExecutionRPC(t *testing.T) {
	f := newExecutionFixture(t)
	reserve, init := f.init(t, "committed")
	owner := init.Owner
	object := &pb.ReadObjectRequest{ObjectId: owner.ObjectId}
	_, err := f.placement.ReadObject(f.ctx, object)
	requireRPCError(t, err, codes.NotFound, pb.ErrorCode_ERROR_CODE_NOT_FOUND)
	init.Changes = []*pb.KeyChange{put("balance", "10"), put("marker", "null"), put("obsolete", "true")}
	wrong := proto.CloneOf(init)
	wrong.Code.Version = "wrong"
	_, err = f.execution.CommitExecution(f.ctx, wrong)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	f.commit(t, init, 2)

	debit := &pb.CommitExecutionRequest{Owner: owner, Operation: invoke(owner, "debit", "debit", "{\"amount\":3}"),
		Code: f.code, ExpectedRevision: 2, Changes: []*pb.KeyChange{put("balance", "7"), {Key: "obsolete"}}, Outcome: success(" 7 ")}
	type result struct {
		reply *pb.CommitExecutionResponse
		err   error
	}
	start, results := make(chan struct{}), make(chan result, 2)
	for _, client := range []pb.ExecutionStateServiceClient{f.execution, f.peerExecution} {
		go func() {
			<-start
			reply, err := client.CommitExecution(f.ctx, debit)
			results <- result{reply, err}
		}()
	}
	close(start)
	revisions := map[uint64]int{}
	for i := 0; i < 2; i++ {
		r := <-results
		if r.err != nil || string(r.reply.GetOutcome().GetResult().GetUtf8()) != " 7 " {
			t.Fatalf("debit outcome: %v, %v", r.reply, r.err)
		}
		revisions[r.reply.AppliedRevision]++
	}
	if revisions[0] != 1 || revisions[3] != 1 {
		t.Fatalf("concurrent revisions: %v", revisions)
	}
	changed := proto.CloneOf(debit)
	changed.Operation.GetInvoke().Argument = asJSON("{\"amount\":4}")
	_, err = f.execution.CommitExecution(f.ctx, changed)
	requireRPCError(t, err, codes.AlreadyExists, pb.ErrorCode_ERROR_CODE_REQUEST_ID_CONFLICT)
	changed.Operation = invoke(owner, init.Operation.GetCreate().RequestId, "read", "null")
	_, err = f.placement.LookupOperation(f.ctx, changed.Operation)
	requireRPCError(t, err, codes.AlreadyExists, pb.ErrorCode_ERROR_CODE_REQUEST_ID_CONFLICT)
	changed.Operation = invoke(owner, "different", "read", "null")
	_, err = f.execution.CommitExecution(f.ctx, changed)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)

	read := &pb.CommitExecutionRequest{Owner: owner, Code: f.code, ExpectedRevision: 3, Operation: invoke(owner, "read", "read", "null"), Outcome: success("7")}
	snapshot, err := f.peerExecution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: owner, CachedRevision: 3, Operation: read.Operation})
	if s := snapshot.GetSnapshot(); err != nil || s.GetRevision() != 3 || s.GetReserved() || s.GetData() != nil {
		t.Fatalf("exact cache hit: %v, %v", s, err)
	}
	f.commit(t, read, 4)
	again, err := f.execution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: owner, Operation: read.Operation})
	if err != nil || !proto.Equal(again.GetCompleted(), read.Outcome) {
		t.Fatalf("read-only receipt: %v, %v", again, err)
	}
	denied := proto.CloneOf(read)
	denied.ExpectedRevision, denied.Operation, denied.Outcome = 4, invoke(owner, "denied", "debit", "100"), rejection("quota exceeded")
	f.commit(t, denied, 5)
	replay, err := f.peerPlacement.LookupOperation(f.ctx, denied.Operation)
	if err != nil || !proto.Equal(replay.GetCompleted(), denied.Outcome) {
		t.Fatalf("rejected debit receipt: %v, %v", replay, err)
	}
	spent, err := f.peerPlacement.ReadObject(f.ctx, object)
	if err != nil || len(spent.GetKv()) != 2 || string(spent.Kv["balance"].GetUtf8()) != "7" || string(spent.Kv["marker"].GetUtf8()) != "null" {
		t.Fatalf("persisted KV: %v, %v", spent, err)
	}
	meta, err := f.placement.DescribeObject(f.ctx, &pb.DescribeObjectRequest{ObjectId: owner.ObjectId})
	if err != nil || !proto.Equal(meta.GetCode(), f.code) || strings.Join(meta.GetMethods(), ",") != "debit,read" {
		t.Fatalf("metadata: %v, %v", meta, err)
	}
	completed, err := f.placement.ReserveCreate(f.ctx, reserve)
	if err != nil || !proto.Equal(completed.GetCompleted(), init.Outcome) {
		t.Fatalf("create replay: %v, %v", completed, err)
	}
}

func TestInitRejectionAndAbandonRPC(t *testing.T) {
	f := newExecutionFixture(t)
	reserve, init := f.init(t, "rejected")
	init.Outcome = rejection("invalid quota")
	f.commit(t, init, 2)
	if response := f.commit(t, init, 0); !proto.Equal(response.Outcome, init.Outcome) {
		t.Fatalf("rejected init replay: %v", response)
	}
	receipt, err := f.peerPlacement.LookupOperation(f.ctx, init.Operation)
	if err != nil || !proto.Equal(receipt.GetCompleted(), init.Outcome) {
		t.Fatalf("rejected init receipt: %v, %v", receipt, err)
	}
	_, err = f.placement.DescribeObject(f.ctx, &pb.DescribeObjectRequest{ObjectId: init.Owner.ObjectId})
	requireRPCError(t, err, codes.NotFound, pb.ErrorCode_ERROR_CODE_NOT_FOUND)
	reserve.Operation.RequestId = "retry-with-new-id"
	reserve.ReservationToken = []byte(f.prefix + "-retry")
	next, err := f.placement.ReserveCreate(f.ctx, reserve)
	if err != nil || next.GetReservation().GetLease().GetOwner().GetEpoch() != 2 {
		t.Fatalf("retry after rejection: %v, %v", next, err)
	}

	_, pending := f.init(t, "abandon")
	abandon := &pb.AbandonCreateRequest{ControllerTerm: f.term, Owner: pending.Owner,
		RequestId: pending.Operation.GetCreate().RequestId, ReservationToken: pending.ReservationToken}
	start := make(chan struct{})
	abandoned := make(chan error, 1)
	go func() {
		<-start
		_, err := f.peerPlacement.AbandonCreate(f.ctx, abandon)
		abandoned <- err
	}()
	close(start)
	committed, commitErr := f.execution.CommitExecution(f.ctx, pending)
	abandonErr := <-abandoned
	if abandonErr == nil {
		requireRPCError(t, commitErr, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
		lookup, err := f.placement.LookupOperation(f.ctx, pending.Operation)
		if err != nil || lookup.GetAbsent() == nil {
			t.Fatalf("abandoned create left a receipt: %v, %v", lookup, err)
		}
	} else {
		requireRPCError(t, abandonErr, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
		if commitErr != nil || committed.GetAppliedRevision() != 2 {
			t.Fatalf("commit lost after abandon failed: %v, %v", committed, commitErr)
		}
	}
}

func TestCommitKVLimitRPC(t *testing.T) {
	f := newExecutionFixture(t)
	_, init := f.init(t, "size-limit")
	const maxKVBytes = 1 << 20
	// Key and two quote bytes bring this pair to exactly 1 MiB.
	init.Changes = []*pb.KeyChange{put("data", "\""+strings.Repeat("x", maxKVBytes-len("data")-2)+"\"")}
	f.commit(t, init, 2)
	overflow := &pb.CommitExecutionRequest{Owner: init.Owner, Code: f.code, ExpectedRevision: 2,
		Operation: invoke(init.Owner, "overflow", "debit", "null"), Changes: []*pb.KeyChange{put("extra", "null")}, Outcome: success("null")}
	_, err := f.execution.CommitExecution(f.ctx, overflow)
	requireRPCError(t, err, codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED)
	lookup, err := f.peerPlacement.LookupOperation(f.ctx, overflow.Operation)
	if err != nil || lookup.GetAbsent() == nil {
		t.Fatalf("overflow left a receipt: %v, %v", lookup, err)
	}
	stored, err := f.peerPlacement.ReadObject(f.ctx, &pb.ReadObjectRequest{ObjectId: init.Owner.ObjectId})
	if err != nil || len(stored.GetKv()) != 1 || len(stored.GetKv()["data"].GetUtf8()) != maxKVBytes-len("data") {
		t.Fatalf("overflow changed KV: %v", err)
	}
	overflow.Changes = append(overflow.Changes, &pb.KeyChange{Key: "data"})
	f.commit(t, overflow, 3)
	stored, err = f.peerPlacement.ReadObject(f.ctx, &pb.ReadObjectRequest{ObjectId: init.Owner.ObjectId})
	if err != nil || len(stored.GetKv()) != 1 || string(stored.GetKv()["extra"].GetUtf8()) != "null" {
		t.Fatalf("replacement KV: %v, %v", stored, err)
	}
}

func TestCommitExpiredLeaseRPC(t *testing.T) {
	f := newExecutionFixture(t)
	_, init := f.init(t, "expired")
	// Observe expiration on PostgreSQL's clock, which can differ from the host.
	for {
		_, err := f.execution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: init.Owner})
		if status.Code(err) == codes.FailedPrecondition {
			requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	init.Changes = []*pb.KeyChange{put("balance", "10")}
	_, err := f.execution.CommitExecution(f.ctx, init)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	result, err := f.peerPlacement.LookupOperation(f.ctx, init.Operation)
	if err != nil || result.GetAbsent() == nil {
		t.Fatalf("expired commit left a receipt: %v, %v", result, err)
	}
	_, err = f.peerPlacement.ReadObject(f.ctx, &pb.ReadObjectRequest{ObjectId: init.Owner.ObjectId})
	requireRPCError(t, err, codes.NotFound, pb.ErrorCode_ERROR_CODE_NOT_FOUND)
}
