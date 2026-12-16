package controller

import (
	"bytes"
	"context"
	"sync"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// scan consumes shortened pages as well as full ones. Each pass starts afresh
// so inserts behind a cursor are eventually observed.
func (c *Controller) scan(ctx context.Context, req *pb.ListPlacementsRequest, visit func([]*pb.PlacementEntry)) error {
	req.PageSize = pageSize
	for ctx.Err() == nil {
		rpc, cancel := context.WithTimeout(ctx, rpcTimeout)
		p, err := c.store.ListPlacements(rpc, req)
		cancel()
		if err != nil {
			return err
		}
		if p == nil {
			return unavailable("empty placement page")
		}
		visit(p.Placements)
		if len(p.NextPageToken) == 0 {
			return nil
		}
		if bytes.Equal(req.PageToken, p.NextPageToken) {
			return unavailable("placement cursor did not advance")
		}
		req.PageToken = p.NextPageToken
	}
	return ctx.Err()
}

func parallel[T any](ctx context.Context, items []T, limit int, visit func(T)) {
	jobs := make(chan T)
	var wg sync.WaitGroup
	for i := 0; i < min(limit, len(items)); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range jobs {
				visit(item)
			}
		}()
	}
	for _, item := range items {
		if ctx.Err() != nil {
			break
		}
		select {
		case jobs <- item:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
}

func workerFilter(id string) *pb.ListPlacementsRequest {
	return &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_WorkerId{WorkerId: id}}
}

func (c *Controller) recoveryLoop(s *session) {
	previous := map[string]bool{}
	lost := map[string]bool{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		ctx, cancel := context.WithTimeout(s.ctx, rpcTimeout)
		ids, err := c.dir.Workers(ctx)
		cancel()
		if err == nil {
			live := map[string]bool{}
			for _, id := range ids {
				live[id] = true
				delete(lost, id)
			}
			for id := range previous {
				if !live[id] {
					lost[id] = true
				}
			}
			previous = live
			visit := func(expired bool) func([]*pb.PlacementEntry) {
				return func(page []*pb.PlacementEntry) {
					parallel(s.ctx, page, recoveryWorkers, func(entry *pb.PlacementEntry) {
						ctx, done := context.WithTimeout(s.ctx, 3*rpcTimeout)
						defer done()
						c.reconcile(ctx, s, entry, live, expired)
					})
				}
			}
			err = c.scan(s.ctx, &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_Pending{Pending: &emptypb.Empty{}}}, visit(false))
			if err == nil {
				s.mu.Lock()
				s.readyForMoves = true
				req := s.planned
				s.mu.Unlock()
				if req != nil {
					task, done := context.WithTimeout(s.ctx, 3*rpcTimeout)
					_ = c.runPlan(task, s, req)
					done()
				}
			}
			for id := range lost {
				if c.scan(s.ctx, workerFilter(id), visit(false)) == nil {
					delete(lost, id)
				}
			}
			_ = c.scan(s.ctx, &pb.ListPlacementsRequest{Filter: &pb.ListPlacementsRequest_Expired{Expired: &emptypb.Empty{}}}, visit(true))
		}
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Controller) reconcile(ctx context.Context, s *session, e *pb.PlacementEntry, live map[string]bool, expired bool) {
	if r := e.GetReservation(); r != nil {
		o := r.GetLease().GetOwner()
		if !ownerValid(o, r.GetOperation().GetObjectId()) || r.GetOperation().GetRequestId() == "" || len(r.ReservationToken) == 0 {
			return
		}
		if expired || !live[o.WorkerId] {
			_, err := c.store.AbandonCreate(ctx, &pb.AbandonCreateRequest{ControllerTerm: s.term, Owner: o, RequestId: r.Operation.RequestId, ReservationToken: r.ReservationToken})
			s.check(err)
		}
		return
	}
	t := e.GetTransfer()
	s.mu.Lock()
	s.recovering++
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.recovering--; s.mu.Unlock() }()
	if t != nil {
		s.observePlan(t)
		if c.resume(ctx, s, t) == nil {
			return
		}
		if t.Phase != pb.TransferPhase_TRANSFER_PHASE_ACTIVATING || (!expired && live[t.TargetWorkerId]) {
			return
		}
	}
	o := e.GetAssigned().GetOwner()
	if t != nil {
		o = t.GetTarget().GetOwner()
	}
	if !ownerValid(o, o.GetObjectId()) {
		return
	}
	polls, err := c.snapshot(ctx)
	if err != nil {
		return
	}
	// An expired generation on the only surviving worker can recover on that
	// same incarnation, but it still requires a fresh epoch and activation.
	target, err := c.choose(o.ObjectId, polls, o.WorkerId)
	if err != nil && live[o.WorkerId] {
		target, err = c.choose(o.ObjectId, polls, "")
	}
	if err != nil {
		return
	}
	req, err := proposal(s, o.ObjectId, target, "recover", o)
	if err != nil {
		return
	}
	if t != nil {
		req.ReplacesTransitionId = &t.TransitionId
	}
	_ = c.begin(ctx, s, req)
}

func (c *Controller) renewLoop(s *session) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		start := time.Now()
		ctx, done := context.WithTimeout(s.ctx, rpcTimeout)
		workers, err := c.dir.Workers(ctx)
		done()
		if err == nil {
			// A reader and a writer can each use a reserved Storage RPC.
			// Keep the pre-pipeline ceiling of four calls per sweep, leaving
			// the other four admission slots for recovery and resolution.
			const renewalWorkers = 2
			parallel(s.ctx, workers, renewalWorkers, func(id string) { c.renewWorker(s, id) })
		} else {
			c.scanFailures.Add(1)
		}
		c.scanNanos.Store(int64(time.Since(start)))
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// The cursor uses immutable object IDs. Reading the next page need not
// wait for the preceding CAS. Keep at most one page ahead and always
// finish this worker's renewals before starting another sweep.
func (c *Controller) renewWorker(s *session, id string) {
	pages := make(chan []*pb.PlacementEntry)
	go func() {
		defer close(pages)
		err := c.scan(s.ctx, workerFilter(id), func(entries []*pb.PlacementEntry) {
			select {
			case pages <- entries:
			case <-s.ctx.Done():
			}
		})
		if err != nil {
			c.scanFailures.Add(1)
		}
	}()
	for entries := range pages {
		// Also cap oversized pages returned by a non-conforming peer.
		for len(entries) > 0 && s.ctx.Err() == nil {
			n := min(len(entries), pageSize)
			c.renew(s, id, entries[:n])
			entries = entries[n:]
		}
	}
}

func (c *Controller) renew(s *session, id string, entries []*pb.PlacementEntry) {
	leases := make(map[string]*pb.OwnerLease, len(entries))
	req := &pb.ConfirmAssignmentsRequest{WorkerId: id}
	for _, e := range entries {
		lease := e.GetAssigned()
		o := lease.GetOwner()
		if !ownerValid(o, o.GetObjectId()) || o.WorkerId != id || lease.GetLeaseUntil() == nil || lease.LeaseUntil.CheckValid() != nil || leases[o.ObjectId] != nil {
			continue
		}
		leases[o.ObjectId] = lease
		req.Assignments = append(req.Assignments, o)
	}
	if len(req.Assignments) == 0 {
		return
	}
	ctx, done := context.WithTimeout(s.ctx, rpcTimeout)
	w, err := c.dir.Worker(ctx, id)
	if err != nil {
		c.scanFailures.Add(1)
		done()
		return
	}
	reply, err := w.ConfirmAssignments(ctx, req)
	done()
	if err != nil || reply.GetWorkerId() != id {
		c.scanFailures.Add(1)
		return
	}
	var confirmed []*pb.LeaseRenewal
	for _, o := range reply.Confirmed {
		l := leases[o.GetObjectId()]
		if l == nil || !proto.Equal(o, l.Owner) {
			continue
		}
		confirmed = append(confirmed, &pb.LeaseRenewal{Owner: l.Owner, ExpectedLeaseUntil: l.LeaseUntil})
		delete(leases, o.ObjectId)
	}
	for len(confirmed) > 0 && s.ctx.Err() == nil {
		n := renewalBatchSize(s.term, confirmed)
		if n == 0 {
			// A single malformed assignment must not block later renewals.
			confirmed = confirmed[1:]
			continue
		}
		ctx, done := context.WithTimeout(s.ctx, rpcTimeout)
		response, err := c.store.RenewLeases(ctx, &pb.RenewLeasesRequest{ControllerTerm: s.term, Renewals: confirmed[:n]})
		done()
		s.check(err)
		if err != nil {
			c.scanFailures.Add(1)
		} else {
			for _, entry := range response.GetResults() {
				if entry.GetCurrent() != nil {
					c.renewed.Add(1)
				}
			}
		}
		confirmed = confirmed[n:]
	}
}

func renewalBatchSize(term uint64, renewals []*pb.LeaseRenewal) int {
	const maxFrameBytes = 4 << 20
	requestSize := proto.Size(&pb.RenewLeasesRequest{ControllerTerm: term})
	responseSize := 0
	// A negative seconds field and maximum nanos cover the largest
	// protobuf encoding of any valid lease timestamp.
	maxTimestamp := &timestamppb.Timestamp{Seconds: -1, Nanos: 999999999}
	for i, renewal := range renewals {
		requestSize += protowire.SizeTag(2) + protowire.SizeBytes(proto.Size(renewal))
		result := &pb.LeaseRenewalResult{
			RequestedOwner: renewal.Owner,
			Outcome: &pb.LeaseRenewalResult_Current{Current: &pb.OwnerLease{
				Owner: renewal.Owner, LeaseUntil: maxTimestamp,
			}},
		}
		responseSize += protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(result))
		if requestSize > maxFrameBytes || responseSize > maxFrameBytes {
			return i
		}
	}
	return len(renewals)
}
