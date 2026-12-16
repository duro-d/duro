package main

import (
	"bytes"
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
	"google.golang.org/protobuf/proto"
)

func TestCreateReservationValidation(t *testing.T) {
	s := &storageRPC{}
	ctx := context.Background()
	for name, input := range map[string]*pb.JsonValue{
		"missing":       nil,
		"empty":         {},
		"duplicate key": {Utf8: []byte("{\"a\":1,\"\\u0061\":2}")},
		"bad surrogate": {Utf8: []byte("\"\\ud800\"")},
	} {
		t.Run(name, func(t *testing.T) {
			req := newCreateRequest("obj", []byte("tok"))
			req.Operation.Input = input
			_, err := s.ReserveCreate(ctx, req)
			requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
		})
	}
	req := newCreateRequest("obj", []byte("tok"))
	req.Operation.Input.Utf8 = []byte(strings.Repeat(" ", maxOperationBytes) + "null")
	_, err := s.ReserveCreate(ctx, req)
	requireRPCError(t, err, codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED)
	_, err = s.AbandonCreate(ctx, &pb.AbandonCreateRequest{})
	requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	_, err = s.RegisterControllerTerm(ctx, &pb.RegisterControllerTermRequest{})
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_CONTROLLER)
}

func newCreateRequest(object string, token []byte) *pb.ReserveCreateRequest {
	return &pb.ReserveCreateRequest{
		ControllerTerm: 1,
		Operation: &pb.CreateOperation{
			ObjectId: object, RequestId: "create", Type: "Counter", Version: "v1",
			Input: &pb.JsonValue{Utf8: []byte("{\"n\":1,\"value\":null}")},
		},
		TargetWorkerId: "first-worker", ReservationToken: token,
	}
}

func createTestClient(t *testing.T, address string) pb.PlacementServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewPlacementServiceClient(conn)
}

func TestCreateReservationRPC(t *testing.T) {
	address := os.Getenv("DURO_STORAGE_TEST_ADDRESS")
	peer := os.Getenv("DURO_STORAGE_TEST_PEER_ADDRESS")
	if address == "" || peer == "" {
		t.Skip("set both Storage test addresses for the two-process PostgreSQL test")
	}
	first, second := createTestClient(t, address), createTestClient(t, peer)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Exercise uint64 beyond the signed range and give each run unique IDs.
	round := time.Now().UnixNano()
	term := uint64(round) + 1<<63
	registerTerm := func(client pb.PlacementServiceClient, value uint64) error {
		_, err := client.RegisterControllerTerm(ctx, &pb.RegisterControllerTermRequest{ControllerTerm: value}, grpc.WaitForReady(true))
		return err
	}
	if err := registerTerm(first, term); err != nil {
		t.Fatal(err)
	}
	if err := registerTerm(second, term); err != nil {
		t.Fatalf("same term on peer: %v", err)
	}
	requireRPCError(t, registerTerm(second, term-1), codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_CONTROLLER)
	pkg := newPackage("Counter", "v1", "export {}")
	if _, err := first.RegisterType(ctx, &pb.RegisterTypeRequest{Code: pkg}); err != nil {
		t.Fatal(err)
	}

	object := fmt.Sprintf("%s:%d", strings.Repeat("д", 1600), round)
	req := newCreateRequest(object, []byte(fmt.Sprintf("%d:first", round)))
	req.ControllerTerm = term
	peerReq := proto.CloneOf(req)
	peerReq.TargetWorkerId = "second-worker"
	peerReq.ReservationToken = []byte(fmt.Sprintf("%d:peer", round))
	peerReq.Operation.Input.Utf8 = []byte("{\"value\":null,\"n\":1.0}")
	type result struct {
		reply *pb.ReserveCreateResponse
		err   error
	}
	start := make(chan struct{})
	responses := make(chan result, 2)
	reserve := func(client pb.PlacementServiceClient, request *pb.ReserveCreateRequest) {
		<-start
		reply, err := client.ReserveCreate(ctx, request)
		responses <- result{reply, err}
	}
	before := time.Now()
	go reserve(first, req)
	go reserve(second, peerReq)
	close(start)
	a, b := <-responses, <-responses
	winner := a.reply.GetReservation()
	if a.err != nil || b.err != nil || winner == nil || !proto.Equal(winner, b.reply.GetReservation()) {
		t.Fatalf("concurrent identical operations: %v, %v", a.err, b.err)
	}
	deadline := winner.GetLease().GetLeaseUntil().AsTime()
	if winner.GetLease().GetOwner().GetEpoch() != 1 || !deadline.After(before.Add(7*time.Second)) ||
		deadline.After(time.Now().Add(11*time.Second)) {
		t.Fatalf("invalid first lease: %v", winner.GetLease())
	}
	if !(bytes.Equal(winner.ReservationToken, req.ReservationToken) && winner.Lease.Owner.WorkerId == req.TargetWorkerId ||
		bytes.Equal(winner.ReservationToken, peerReq.ReservationToken) && winner.Lease.Owner.WorkerId == peerReq.TargetWorkerId) {
		t.Fatalf("lease and token point to different proposals")
	}
	loser := proto.CloneOf(req)
	loser.Operation.Input.Utf8 = []byte("false")
	_, err := second.ReserveCreate(ctx, loser)
	requireRPCError(t, err, codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)

	abandon := &pb.AbandonCreateRequest{
		ControllerTerm: term, Owner: winner.Lease.Owner,
		RequestId: winner.Operation.RequestId, ReservationToken: winner.ReservationToken,
	}
	wrong := proto.CloneOf(abandon)
	wrong.RequestId = "some-other-request"
	_, err = second.AbandonCreate(ctx, wrong)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	wrong = proto.CloneOf(abandon)
	wrong.Owner.Epoch++
	_, err = first.AbandonCreate(ctx, wrong)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)

	if err := registerTerm(second, term+1); err != nil {
		t.Fatal(err)
	}
	_, err = first.AbandonCreate(ctx, abandon)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_CONTROLLER)
	_, err = first.ReserveCreate(ctx, req)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_CONTROLLER)
	req.ControllerTerm++
	current, err := first.ReserveCreate(ctx, req)
	if err != nil || !proto.Equal(current.GetReservation(), winner) {
		t.Fatalf("controller change replaced an existing lease: %v", err)
	}

	abandon.ControllerTerm++
	if _, err := first.AbandonCreate(ctx, abandon); err != nil {
		t.Fatal(err)
	}
	retired := proto.CloneOf(req)
	retired.ReservationToken = winner.ReservationToken
	_, err = second.ReserveCreate(ctx, retired)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	retired.Operation.ObjectId += "-another"
	_, err = second.ReserveCreate(ctx, retired)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)

	fresh := proto.CloneOf(req)
	fresh.ReservationToken = []byte(fmt.Sprintf("%d:fresh", round))
	next, err := second.ReserveCreate(ctx, fresh)
	if err != nil || next.GetReservation().GetLease().GetOwner().GetEpoch() != 2 {
		t.Fatalf("new reservation must advance epoch: %v", err)
	}
	if _, err := second.AbandonCreate(ctx, abandon); err != nil {
		t.Fatalf("repeat abandon of old token: %v", err)
	}
	repeated, err := first.ReserveCreate(ctx, fresh)
	if err != nil || !proto.Equal(next, repeated) {
		t.Fatalf("abandon retry changed new reservation: %v", err)
	}

	unregistered := proto.CloneOf(fresh)
	unregistered.Operation.ObjectId += "-missing"
	unregistered.Operation.Version = "missing"
	unregistered.ReservationToken = []byte(fmt.Sprintf("%d:missing", round))
	_, err = second.ReserveCreate(ctx, unregistered)
	requireRPCError(t, err, codes.NotFound, pb.ErrorCode_ERROR_CODE_NOT_FOUND)
}
