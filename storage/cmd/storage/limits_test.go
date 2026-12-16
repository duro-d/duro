package main

import (
	"strings"
	"testing"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestExecutionSizeLimits(t *testing.T) {
	jsonOfSize := func(size int) string { return "\"" + strings.Repeat("x", size-2) + "\"" }
	for _, over := range []int{0, 1} {
		invokeOp := &pb.InvokeOperation{ObjectId: "объект", RequestId: "one", Method: "go"}
		invokeOp.Argument = asJSON(jsonOfSize(maxOperationBytes + over - len(invokeOp.ObjectId) - len(invokeOp.RequestId) - len(invokeOp.Method)))
		create := &pb.CreateOperation{ObjectId: "объект", RequestId: "two", Type: "Quota", Version: "v1"}
		create.Input = asJSON(jsonOfSize(maxOperationBytes + over - len(create.ObjectId) - len(create.RequestId) - len(create.Type) - len(create.Version)))
		key := strings.Repeat("я", 128)
		for name, err := range map[string]error{
			"invoke":           validateOperation(&pb.LookupOperationRequest{Operation: &pb.LookupOperationRequest_Invoke{Invoke: invokeOp}}),
			"create":           validateCreateOperation(create),
			"result":           validateCommitChanges(success(jsonOfSize(maxOperationBytes+over)), nil),
			"domain rejection": validateCommitChanges(rejection(strings.Repeat("x", maxOperationBytes+over)), nil),
			"key":              validateCommitChanges(success("null"), []*pb.KeyChange{{Key: key + strings.Repeat("x", over)}}),
			"buffer":           validateCommitChanges(success("null"), []*pb.KeyChange{{Key: key}, put("a", jsonOfSize(database.MaxKVBytes+over-len(key)-1))}),
		} {
			if over == 1 {
				requireRPCError(t, err, codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED)
			} else if err != nil {
				t.Errorf("%s at the limit: %v", name, err)
			}
		}
	}
}

func TestShortKeySnapshotFitsFrame(t *testing.T) {
	keys := make(map[string]*pb.JsonValue)
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	for a := range len(alphabet) {
		for b := range len(alphabet) {
			for c := range len(alphabet) {
				if len(keys) == database.MaxKVBytes/4 {
					break
				}
				keys[string([]byte{alphabet[a], alphabet[b], alphabet[c]})] = asJSON("0")
			}
		}
	}
	keys["tail"] = asJSON("\"" + strings.Repeat("x", database.MaxKVBytes-len(keys)*4-6) + "\"")
	reply := &pb.LoadExecutionResponse{Observation: &pb.LoadExecutionResponse_Snapshot{Snapshot: &pb.ExecutionSnapshot{
		Data: &pb.ReadObjectResponse{Kv: keys}, Revision: 1,
	}}}
	if size := proto.Size(reply); size > database.MaxRPCBytes {
		t.Fatalf("short-key snapshot encodes to %d bytes", size)
	}
}
