package main

import (
	"os"
	"sync"
	"testing"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	testDraining   = pb.TransferPhase_TRANSFER_PHASE_DRAINING
	testActivating = pb.TransferPhase_TRANSFER_PHASE_ACTIVATING
	testComplete   = pb.TransferPhase_TRANSFER_PHASE_COMPLETE
)

func seedTransfer(t *testing.T, f *executionFixture, name string) (*pb.BeginTransferRequest, *pb.CommitExecutionRequest) {
	t.Helper()
	_, init := f.init(t, name)
	init.Changes = []*pb.KeyChange{put("balance", "10")}
	f.commit(t, init, 2)
	owner := init.Owner
	current, err := f.placement.GetOwner(f.ctx, &pb.GetOwnerRequest{ObjectId: owner.ObjectId})
	if err != nil || !proto.Equal(current.GetActive().GetOwner(), owner) {
		t.Fatalf("initial owner: %v, %v", current, err)
	}
	return &pb.BeginTransferRequest{ControllerTerm: f.term, ObjectId: owner.ObjectId,
			Source: owner, TargetWorkerId: "target", TransitionId: f.prefix + "-" + name + "-move"},
		&pb.CommitExecutionRequest{Owner: owner, Code: f.code, ExpectedRevision: 2, Operation: invoke(owner, "pay", "debit", "3"),
			Changes: []*pb.KeyChange{put("balance", "7")}, Outcome: success(" 7 ")}
}

func beginTransfer(t *testing.T, f *executionFixture, req *pb.BeginTransferRequest, phase pb.TransferPhase) *pb.PlacementTransfer {
	t.Helper()
	reply, err := f.placement.BeginTransfer(f.ctx, req)
	if err != nil || reply.GetTransfer().GetPhase() != phase {
		t.Fatalf("begin %s: %v, %v", phase, reply, err)
	}
	return reply.Transfer
}

func fenceTransfer(t *testing.T, f *executionFixture, req *pb.FenceTransferRequest, phase pb.TransferPhase) *pb.PlacementTransfer {
	t.Helper()
	reply, err := f.peerPlacement.FenceTransfer(f.ctx, req)
	if err != nil || reply.GetTransfer().GetPhase() != phase {
		t.Fatalf("fence %s: %v, %v", phase, reply, err)
	}
	return reply.Transfer
}

func requireDrainPhase(t *testing.T, f *executionFixture, req *pb.BeginTransferRequest, phase pb.TransferPhase) {
	t.Helper()
	reply, err := f.peerExecution.CheckDrain(f.ctx, &pb.CheckDrainRequest{Source: req.Source, TransitionId: req.TransitionId})
	if err != nil || reply.GetTransfer().GetPhase() != phase {
		t.Fatalf("drain %s: %v, %v", phase, reply, err)
	}
}

func requireRouteClosed(t *testing.T, f *executionFixture, id string) {
	t.Helper()
	_, err := f.placement.GetOwner(f.ctx, &pb.GetOwnerRequest{ObjectId: id})
	requireRPCError(t, err, codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
}

func drainAcknowledged(req *pb.BeginTransferRequest) *pb.FenceTransferRequest {
	return &pb.FenceTransferRequest{ControllerTerm: req.ControllerTerm, Source: req.Source,
		TransitionId: req.TransitionId, Authority: &pb.FenceTransferRequest_DrainAcknowledged{DrainAcknowledged: &emptypb.Empty{}}}
}

func TestTransferCommitRace(t *testing.T) {
	f, pauseCommit := newResolveFixture(t)
	for _, commitWins := range []bool{true, false} {
		name, balance := "fence-first", "10"
		if commitWins {
			name, balance = "commit-first", "7"
		}
		t.Run(name, func(t *testing.T) {
			begin, commit := seedTransfer(t, f, name)
			if planned := beginTransfer(t, f, begin, testDraining); !proto.Equal(planned.GetSource().GetOwner(), commit.Owner) || planned.Target != nil {
				t.Fatalf("invalid drain plan: %v", planned)
			}
			requireRouteClosed(t, f, begin.ObjectId)
			requireDrainPhase(t, f, begin, testDraining)
			_, err := f.execution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: commit.Owner, Operation: commit.Operation})
			requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
			_, err = f.execution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: commit.Owner})
			requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)

			pause, late := pauseCommit(commit, commitWins)
			fence := drainAcknowledged(begin)
			type fenceResult struct {
				reply *pb.FenceTransferResponse
				err   error
			}
			replies := make(chan fenceResult, 2)
			var started sync.WaitGroup
			started.Add(2)
			for _, client := range []pb.PlacementServiceClient{f.placement, f.peerPlacement} {
				go func() {
					started.Done()
					started.Wait()
					reply, err := client.FenceTransfer(f.ctx, fence)
					replies <- fenceResult{reply, err}
				}()
			}
			a, b := <-replies, <-replies
			grant := a.reply.GetTransfer()
			if a.err != nil || b.err != nil || grant.GetPhase() != testActivating ||
				!proto.Equal(grant, b.reply.GetTransfer()) {
				t.Fatalf("concurrent fences got different grants: %v / %v", a.err, b.err)
			}
			target := grant.GetTarget().GetOwner()
			if target.GetEpoch() != commit.Owner.Epoch+1 || target.GetWorkerId() != begin.TargetWorkerId {
				t.Fatalf("wrong grant: %v", grant)
			}
			if !commitWins {
				close(pause.release)
				requireRPCError(t, (<-late).err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
			} else if result := <-late; result.err == nil {
				t.Fatal("commit reply was expected to be lost")
			}
			receipt, err := f.peerExecution.ResolveCommit(f.ctx, resolutionFor(commit))
			if err != nil || (commitWins && !proto.Equal(receipt.GetResolution().GetCompleted(), commit.Outcome)) ||
				(!commitWins && receipt.GetResolution().GetAbsent() == nil) {
				t.Fatalf("resolution after fence: %v, %v", receipt, err)
			}
			requireDrainPhase(t, f, begin, testActivating)
			requireRouteClosed(t, f, begin.ObjectId)
			if retry := fenceTransfer(t, f, fence, testActivating); !proto.Equal(retry, grant) {
				t.Fatal("fence retry allocated a different grant")
			}
			if retry := beginTransfer(t, f, begin, testActivating); !proto.Equal(retry, grant) {
				t.Fatal("begin retry did not read persisted grant")
			}
			_, err = f.peerExecution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: target, TransitionId: "other"})
			requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
			_, err = f.peerExecution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: target, TransitionId: begin.TransitionId, Operation: commit.Operation})
			requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
			targetCommit := proto.CloneOf(commit)
			targetCommit.Owner, targetCommit.ExpectedRevision = target, 1
			_, err = f.peerExecution.CommitExecution(f.ctx, targetCommit)
			requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)

			loaded, err := f.peerExecution.LoadExecution(f.ctx, &pb.LoadExecutionRequest{Owner: target, TransitionId: begin.TransitionId})
			snapshot := loaded.GetSnapshot()
			if err != nil || snapshot.GetRevision() != 1 || string(snapshot.GetData().GetKv()["balance"].GetUtf8()) != balance {
				t.Fatalf("activation snapshot: %v, %v", snapshot, err)
			}
			finish := &pb.FinishTransferRequest{ControllerTerm: f.term, TransitionId: begin.TransitionId, ActivatedOwner: target}
			for i := 0; i < 2; i++ {
				if _, err := f.placement.FinishTransfer(f.ctx, finish); err != nil {
					t.Fatal(err)
				}
			}
			requireDrainPhase(t, f, begin, testComplete)
			current, err := f.placement.GetOwner(f.ctx, &pb.GetOwnerRequest{ObjectId: begin.ObjectId})
			if err != nil || !proto.Equal(current.GetActive().GetOwner(), target) {
				t.Fatalf("route after finish: %v, %v", current, err)
			}
			if commitWins {
				targetCommit.Changes = nil
				if replay := f.commit(t, targetCommit, 0); !proto.Equal(replay.Outcome, commit.Outcome) {
					t.Fatalf("receipt did not follow the object: %v", replay)
				}
			} else {
				f.commit(t, targetCommit, 2)
			}
		})
	}
}

func expireTransferLease(t *testing.T, f *executionFixture, id string) {
	t.Helper()
	pool := openResolveDatabase(t, f.ctx, os.Getenv("DURO_STORAGE_TEST_DATABASE_URL"))
	// Advance the isolated fixture's deadline using PostgreSQL's clock.
	result, err := pool.Exec(f.ctx, "UPDATE objects SET lease_until = clock_timestamp() - interval '1 second' WHERE object_id = $1", []byte(id))
	if err != nil || result.RowsAffected() != 1 {
		t.Fatalf("expire lease: %v", err)
	}
}

func TestTransferRecoveryAndReplacement(t *testing.T) {
	f, _ := newResolveFixture(t)
	begin, _ := seedTransfer(t, f, "expired")
	beginTransfer(t, f, begin, testDraining)
	fence := drainAcknowledged(begin)
	fence.Authority = &pb.FenceTransferRequest_RequireExpiredLease{RequireExpiredLease: &emptypb.Empty{}}
	_, err := f.peerPlacement.FenceTransfer(f.ctx, fence)
	requireRPCError(t, err, codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
	if _, err := f.peerPlacement.RegisterControllerTerm(f.ctx, &pb.RegisterControllerTermRequest{ControllerTerm: f.term + 1}); err != nil {
		t.Fatal(err)
	}
	_, err = f.placement.FenceTransfer(f.ctx, fence)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_CONTROLLER)
	fence.ControllerTerm++
	begin.ControllerTerm++
	beginTransfer(t, f, begin, testDraining)
	expireTransferLease(t, f, begin.ObjectId)
	grant := fenceTransfer(t, f, fence, testActivating)
	replacement := &pb.BeginTransferRequest{ControllerTerm: fence.ControllerTerm, ObjectId: begin.ObjectId, Source: grant.Target.Owner,
		TransitionId: begin.TransitionId + "-replacement", TargetWorkerId: "healthy-worker", ReplacesTransitionId: &begin.TransitionId}
	_, err = f.peerPlacement.BeginTransfer(f.ctx, replacement)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	expireTransferLease(t, f, begin.ObjectId)
	oldFinish := &pb.FinishTransferRequest{ControllerTerm: fence.ControllerTerm, TransitionId: begin.TransitionId, ActivatedOwner: grant.Target.Owner}
	_, err = f.placement.FinishTransfer(f.ctx, oldFinish)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	newGrant := beginTransfer(t, f, replacement, testActivating)
	if newGrant.Target.Owner.Epoch != grant.Target.Owner.Epoch+1 {
		t.Fatalf("replacement epoch: %v", newGrant)
	}
	_, err = f.peerPlacement.FinishTransfer(f.ctx, oldFinish)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	_, err = f.peerPlacement.FenceTransfer(f.ctx, fence)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	_, err = f.peerExecution.CheckDrain(f.ctx, &pb.CheckDrainRequest{Source: begin.Source, TransitionId: begin.TransitionId})
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
	requireDrainPhase(t, f, replacement, testActivating)
	requireRouteClosed(t, f, begin.ObjectId)

	finish := &pb.FinishTransferRequest{ControllerTerm: fence.ControllerTerm, TransitionId: replacement.TransitionId, ActivatedOwner: newGrant.Target.Owner}
	if _, err := f.placement.FinishTransfer(f.ctx, finish); err != nil {
		t.Fatal(err)
	}
	reuse := proto.CloneOf(begin)
	reuse.Source = newGrant.Target.Owner
	_, err = f.peerPlacement.BeginTransfer(f.ctx, reuse)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
}

func TestTransferFirstAssignment(t *testing.T) {
	f, _ := newResolveFixture(t)
	begin, _ := seedTransfer(t, f, "unassigned")
	pool := openResolveDatabase(t, f.ctx, os.Getenv("DURO_STORAGE_TEST_DATABASE_URL"))
	_, err := pool.Exec(f.ctx, "UPDATE objects SET worker_id = NULL, lease_until = NULL WHERE object_id = $1", []byte(begin.ObjectId))
	if err != nil {
		t.Fatal(err)
	}
	response, err := f.placement.GetOwner(f.ctx, &pb.GetOwnerRequest{ObjectId: begin.ObjectId})
	if err != nil || response.GetUnassigned() == nil {
		t.Fatalf("unassigned object: %v, %v", response, err)
	}
	original := begin.Source
	begin.Source = nil
	grant := beginTransfer(t, f, begin, testActivating)
	if grant.Source != nil || grant.Target.Owner.Epoch != original.Epoch+1 {
		t.Fatalf("first assignment: %v", grant)
	}
}
