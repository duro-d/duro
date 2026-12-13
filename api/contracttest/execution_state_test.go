package contracttest

import (
	"context"
	"net"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type executionState struct {
	pb.UnimplementedExecutionStateServiceServer
	requests chan *pb.CommitExecutionRequest
}

func (s executionState) CommitExecution(_ context.Context, req *pb.CommitExecutionRequest) (*pb.CommitExecutionResponse, error) {
	s.requests <- req
	return &pb.CommitExecutionResponse{Outcome: req.Outcome, AppliedRevision: req.ExpectedRevision + 1}, nil
}

func (s executionState) ResolveCommit(_ context.Context, req *pb.ResolveCommitRequest) (*pb.ResolveCommitResponse, error) {
	commit := <-s.requests
	if !proto.Equal(commit.Owner, req.Owner) || !proto.Equal(commit.Operation, req.Operation) || commit.ExpectedRevision != req.ExpectedRevision {
		return nil, context.Canceled
	}
	return &pb.ResolveCommitResponse{Resolution: &pb.LookupOperationResponse{
		Observation: &pb.LookupOperationResponse_Completed{Completed: commit.Outcome},
	}}, nil
}

func TestExecutionStateWire(t *testing.T) {
	socket := bufconn.Listen(4 << 20)
	server := grpc.NewServer()
	s := executionState{requests: make(chan *pb.CommitExecutionRequest, 1)}
	pb.RegisterExecutionStateServiceServer(server, s)
	go func() { _ = server.Serve(socket) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///execution-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return socket.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := pb.NewExecutionStateServiceClient(conn)
	null := &pb.JsonValue{Utf8: []byte("null")}
	request := &pb.CommitExecutionRequest{
		Owner: &pb.Owner{ObjectId: "auction:1", WorkerId: "A", Epoch: 7},
		Operation: &pb.LookupOperationRequest{Operation: &pb.LookupOperationRequest_Invoke{Invoke: &pb.InvokeOperation{
			ObjectId: "auction:1", RequestId: "close:1", Method: "close", Argument: null,
		}}},
		Code:             &pb.CodeRef{Type: "Auction", Version: "1", Sha256: make([]byte, 32)},
		ExpectedRevision: 12,
		Changes:          []*pb.KeyChange{{Key: "bidder", Value: null}, {Key: "pending"}},
		Outcome:          &pb.OperationResult{Outcome: &pb.OperationResult_Result{Result: null}},
	}
	result, err := client.CommitExecution(ctx, request)
	if err != nil || !proto.Equal(result.GetOutcome(), request.Outcome) || result.GetAppliedRevision() != 13 {
		t.Fatalf("commit = %v, %v", result, err)
	}
	wire := <-s.requests
	if !proto.Equal(wire, request) || wire.Changes[0].Value == nil || wire.Changes[1].Value != nil {
		t.Fatalf("wire = %v", wire)
	}
	s.requests <- wire
	reply, err := client.ResolveCommit(ctx, &pb.ResolveCommitRequest{
		Owner: request.Owner, Operation: request.Operation, ExpectedRevision: request.ExpectedRevision,
	})
	if err != nil || !proto.Equal(reply.GetResolution().GetCompleted(), request.Outcome) {
		t.Fatalf("resolve = %v, %v", reply, err)
	}
}
