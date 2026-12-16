package main

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestLeaseRenewalRPC(t *testing.T) {
	f, _ := newResolveFixture(t)
	active, _ := seedTransfer(t, f, "active")
	moving, _ := seedTransfer(t, f, "moving")
	beginTransfer(t, f, moving, testDraining)
	_, reserved := f.init(t, "reserved")
	expired, _ := seedTransfer(t, f, "expired")
	getLease := func(owner *pb.Owner) *pb.OwnerLease {
		reply, err := f.placement.GetOwner(f.ctx, &pb.GetOwnerRequest{ObjectId: owner.ObjectId})
		if err != nil {
			t.Fatal(err)
		}
		return reply.GetActive()
	}
	first := getLease(active.Source)
	oldExpired := getLease(expired.Source)
	expireTransferLease(t, f, expired.ObjectId)
	staleOwner := proto.CloneOf(active.Source)
	staleOwner.Epoch++
	req := &pb.RenewLeasesRequest{ControllerTerm: f.term, Renewals: []*pb.LeaseRenewal{
		{Owner: moving.Source, ExpectedLeaseUntil: first.LeaseUntil},
		{Owner: first.Owner, ExpectedLeaseUntil: first.LeaseUntil},
		{Owner: reserved.Owner, ExpectedLeaseUntil: first.LeaseUntil},
		{Owner: oldExpired.Owner, ExpectedLeaseUntil: oldExpired.LeaseUntil},
		{Owner: staleOwner, ExpectedLeaseUntil: first.LeaseUntil},
		{Owner: first.Owner, ExpectedLeaseUntil: first.LeaseUntil},
		{Owner: &pb.Owner{ObjectId: "missing", WorkerId: "missing", Epoch: 1}, ExpectedLeaseUntil: first.LeaseUntil},
		{Owner: first.Owner},
	}}
	type renewal struct {
		reply *pb.RenewLeasesResponse
		err   error
	}
	start, replies := make(chan struct{}), make(chan renewal, 2)
	for _, client := range []pb.PlacementServiceClient{f.placement, f.peerPlacement} {
		go func() {
			<-start
			reply, err := client.RenewLeases(f.ctx, req)
			replies <- renewal{reply, err}
		}()
	}
	close(start)
	a, b := <-replies, <-replies
	if a.err != nil || b.err != nil || !proto.Equal(a.reply, b.reply) || len(a.reply.GetResults()) != len(req.Renewals) {
		t.Fatalf("concurrent renewal did not converge: %v / %v", a.err, b.err)
	}
	for i, result := range a.reply.Results {
		if !proto.Equal(result.GetRequestedOwner(), req.Renewals[i].Owner) {
			t.Fatalf("response order changed at %d", i)
		}
		if i == 1 || i == 5 {
			if !result.GetCurrent().GetLeaseUntil().AsTime().After(first.LeaseUntil.AsTime()) {
				t.Fatalf("lease did not extend: %v", result)
			}
		} else if result.GetRejected() == nil {
			t.Fatalf("entry %d should be rejected: %v", i, result)
		}
	}
	persisted := getLease(first.Owner)
	if !proto.Equal(persisted, a.reply.Results[1].GetCurrent()) {
		t.Fatal("duplicate observation extended the lease again")
	}
	stale := proto.CloneOf(req)
	stale.ControllerTerm--
	_, err := f.placement.RenewLeases(f.ctx, stale)
	requireRPCError(t, err, codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_CONTROLLER)
	oversize := &pb.RenewLeasesRequest{ControllerTerm: f.term, Renewals: make([]*pb.LeaseRenewal, 129)}
	_, err = f.placement.RenewLeases(f.ctx, oversize)
	requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
}

func scanRecoveryPages(t *testing.T, f *executionFixture, req *pb.ListPlacementsRequest) (map[string]bool, int) {
	t.Helper()
	found := make(map[string]bool)
	page, after := 0, ""
	for {
		reply, err := f.peerPlacement.ListPlacements(f.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		page++
		if proto.Size(reply) > database.MaxRPCBytes || len(reply.Placements) > database.MaxPlacementBatch {
			t.Fatalf("oversized page %d", page)
		}
		for _, entry := range reply.Placements {
			var id string
			switch {
			case entry.GetReservation() != nil:
				id = entry.GetReservation().GetOperation().GetObjectId()
			case entry.GetTransfer() != nil:
				id = entry.GetTransfer().GetObjectId()
			default:
				id = entry.GetAssigned().GetOwner().GetObjectId()
			}
			if id <= after {
				t.Fatalf("unordered or duplicate ID %q after %q", id, after)
			}
			after, found[id] = id, true
		}
		if len(reply.NextPageToken) == 0 {
			return found, page
		}
		if len(reply.Placements) == 0 {
			t.Fatal("continuation without progress")
		}
		req.PageToken = reply.NextPageToken
	}
}

func TestPlacementRecoveryRPC(t *testing.T) {
	f, _ := newResolveFixture(t)
	worker := f.prefix + "-worker"
	prefix := strings.Repeat("ж", 150) + f.prefix
	ids := []string{prefix + "а", prefix + "б", prefix + "в"}
	for _, id := range []string{ids[2], ids[0], ids[1]} {
		req := newCreateRequest(id, []byte(id))
		req.ControllerTerm, req.Operation.Type, req.TargetWorkerId = f.term, f.code.Type, worker
		if _, err := f.placement.ReserveCreate(f.ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	moving, _ := seedTransfer(t, f, "move")
	moving.TargetWorkerId = worker
	beginTransfer(t, f, moving, testDraining)
	grant := fenceTransfer(t, f, drainAcknowledged(moving), testActivating)
	expireTransferLease(t, f, ids[0])
	byWorker := &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_WorkerId{WorkerId: worker}, PageSize: 1}
	first, err := f.placement.ListPlacements(f.ctx, byWorker)
	if err != nil || len(first.GetNextPageToken()) == 0 {
		t.Fatalf("first page: %v", err)
	}
	other := &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_Pending{Pending: &emptypb.Empty{}}, PageToken: first.NextPageToken}
	_, err = f.placement.ListPlacements(f.ctx, other)
	requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	other.PageToken = []byte{0xff}
	_, err = f.placement.ListPlacements(f.ctx, other)
	requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)

	found, pages := scanRecoveryPages(t, f, byWorker)
	if len(found) != 4 || pages != 4 || !found[moving.ObjectId] || !found[ids[0]] || !found[ids[1]] || !found[ids[2]] {
		t.Fatalf("worker scan returned %d objects on %d pages", len(found), pages)
	}
	oldSource := &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_WorkerId{WorkerId: moving.Source.WorkerId}}
	found, _ = scanRecoveryPages(t, f, oldSource)
	if !found[moving.ObjectId] {
		t.Fatal("activating transition missing from source scan")
	}
	pending := &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_Pending{Pending: &emptypb.Empty{}}}
	found, _ = scanRecoveryPages(t, f, pending)
	if !found[moving.ObjectId] || !found[ids[2]] {
		t.Fatal("pending filter missed work")
	}
	expired := &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_Expired{Expired: &emptypb.Empty{}}}
	found, _ = scanRecoveryPages(t, f, expired)
	if !found[ids[0]] || found[ids[1]] {
		t.Fatal("expired filter did not use database deadline")
	}

	finish := &pb.FinishTransferRequest{ControllerTerm: f.term, TransitionId: moving.TransitionId, ActivatedOwner: grant.Target.Owner}
	if _, err := f.placement.FinishTransfer(f.ctx, finish); err != nil {
		t.Fatal(err)
	}
	found, _ = scanRecoveryPages(t, f, &pb.ListPlacementsRequest{Filter: pending.Filter})
	if found[moving.ObjectId] {
		t.Fatal("completed transition is in pending scan")
	}

	// The long binary tokens make the frame limit shorten the page before its row limit.
	largePrefix := f.prefix + "-wide-"
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("%s%02d", largePrefix, i)
		req := newCreateRequest(id, append([]byte(id), make([]byte, 1<<20)...))
		req.ControllerTerm, req.Operation.Type, req.TargetWorkerId = f.term, f.code.Type, largePrefix
		// The test server uses a 4 MiB frame by default.
		if _, err := f.placement.ReserveCreate(f.ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	found, pages = scanRecoveryPages(t, f, &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_WorkerId{WorkerId: largePrefix}})
	if len(found) != 5 || pages != 2 {
		t.Fatalf("byte-limited scan: %d entries, %d pages", len(found), pages)
	}
}

func TestPlacementRecoveryLargeScan(t *testing.T) {
	if os.Getenv("DURO_STORAGE_TEST_LARGE_SCAN") != "1" {
		t.Skip("enable the dedicated large scan")
	}
	f, _ := newResolveFixture(t)
	pool := openResolveDatabase(t, f.ctx, os.Getenv("DURO_STORAGE_TEST_DATABASE_URL"))
	const count = 100000
	worker := f.prefix + "-large"
	_, err := pool.Exec(f.ctx, `
		INSERT INTO objects (object_id, identity_hash, published, package_id, epoch, revision, worker_id, lease_until)
		SELECT id, sha256(id), true, (SELECT id FROM packages WHERE type = convert_to('ResolveQuota', 'UTF8')),
			1, 1, $1, clock_timestamp() + CASE WHEN i % 10 = 0 THEN interval '-1 minute' ELSE interval '1 hour' END
		FROM generate_series(1,$2) i CROSS JOIN LATERAL (
			SELECT convert_to($3 || lpad(i::text, 6, '0'), 'UTF8') AS id
		) keys`, []byte(worker), count, worker)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(f.ctx, "ANALYZE objects"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	found, pages := scanRecoveryPages(t, f, &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_WorkerId{WorkerId: worker}})
	workerDuration := time.Since(start)
	start = time.Now()
	expired, expiredPages := scanRecoveryPages(t, f, &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_Expired{Expired: &emptypb.Empty{}}})
	expiredDuration := time.Since(start)
	ownExpired := 0
	for id := range expired {
		if strings.HasPrefix(id, worker) {
			ownExpired++
		}
	}
	if len(found) != count || ownExpired != count/10 {
		t.Fatalf("scan coverage: %d objects, %d expired", len(found), ownExpired)
	}
	t.Logf("worker scan: %d objects, %d pages, %s; expired scan: %d fixture leases out of %d, %d pages, %s",
		len(found), pages, workerDuration, ownExpired, len(expired), expiredPages, expiredDuration)
}
