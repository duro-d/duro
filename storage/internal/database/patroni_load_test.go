package database

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

type loadTrial struct {
	f      patroniFixture
	term   uint64
	code   *pb.CodeRef
	prefix string
}

type loadObject struct {
	lease    *pb.OwnerLease
	revision uint64
	balance  int
}

func newLoadTrial(t *testing.T) loadTrial {
	t.Helper()
	project := os.Getenv("DURO_STORAGE_TEST_PATRONI_PROJECT")
	if !strings.HasPrefix(project, "duro-storage-") {
		t.Skip("set DURO_STORAGE_TEST_PATRONI_PROJECT to the dedicated Compose lab")
	}
	manager, err := NewPrimaryManager(os.Getenv("DURO_STORAGE_DATABASE_URL"), os.Getenv("DURO_STORAGE_PATRONI_NODES"), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)
	now := time.Now().UnixNano()
	trial := loadTrial{f: patroniFixture{t: t, manager: manager, project: project},
		term: uint64(now) + 1<<63, prefix: fmt.Sprintf("load-%d", now)}
	trial.f.ready()
	if err := trial.f.primaryWork(func(ctx context.Context) error {
		if err := RegisterControllerTerm(ctx, nil, trial.term); err != nil {
			return err
		}
		bundle := []byte("export {}")
		trial.code, err = RegisterPackage(ctx, nil, &pb.CodePackage{Bundle: bundle, Manifest: &pb.CodeManifest{
			Code:    &pb.CodeRef{Type: "PatroniLoad", Version: "v1", Sha256: shaForHA(bundle)},
			Runtime: "javascript-v8", Format: "esm",
		}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return trial
}

func (l loadTrial) create(ctx context.Context, index, balance int) (loadObject, error) {
	id := fmt.Sprintf("%s-%d", l.prefix, index)
	create := &pb.CreateOperation{ObjectId: id, RequestId: "init", Type: l.code.Type, Version: l.code.Version,
		Input: &pb.JsonValue{Utf8: []byte("null")}}
	res, err := ReserveCreate(ctx, nil, &pb.ReserveCreateRequest{ControllerTerm: l.term, Operation: create,
		ReservationToken: []byte(id), TargetWorkerId: "load-worker"})
	if err != nil {
		return loadObject{}, err
	}
	lease := res.GetReservation().GetLease()
	reply, err := CommitExecution(ctx, nil, &pb.CommitExecutionRequest{Owner: lease.GetOwner(), Operation: wrapCreate(create),
		Code: l.code, ExpectedRevision: 1, ReservationToken: []byte(id), Changes: balanceChange(balance),
		Outcome: haResult(strconv.Itoa(balance))})
	if err != nil {
		return loadObject{}, err
	}
	return loadObject{lease, reply.AppliedRevision, balance}, nil
}

func (l loadTrial) seed(count, balance int) []loadObject {
	l.f.t.Helper()
	items := make([]loadObject, count)
	for i := range items {
		if err := l.f.primaryWork(func(ctx context.Context) error {
			var err error
			items[i], err = l.create(ctx, i, balance)
			return err
		}); err != nil {
			l.f.t.Fatal(err)
		}
	}
	return items
}

func balanceChange(balance int) []*pb.KeyChange {
	return []*pb.KeyChange{{Key: "balance", Value: &pb.JsonValue{Utf8: []byte(strconv.Itoa(balance))}}}
}

func (l loadTrial) debit(item loadObject) *pb.CommitExecutionRequest {
	owner := item.lease.Owner
	return &pb.CommitExecutionRequest{Owner: owner, Code: l.code, ExpectedRevision: item.revision,
		Operation: &pb.LookupOperationRequest{Operation: &pb.LookupOperationRequest_Invoke{Invoke: &pb.InvokeOperation{
			ObjectId: owner.ObjectId, RequestId: fmt.Sprintf("pay-%d", item.revision), Method: "debit",
			Argument: &pb.JsonValue{Utf8: []byte("1")},
		}}}, Changes: balanceChange(item.balance - 1), Outcome: haResult(strconv.Itoa(item.balance - 1))}
}

func (l loadTrial) renew(ctx context.Context, items []loadObject) error {
	req := &pb.RenewLeasesRequest{ControllerTerm: l.term}
	for _, item := range items {
		req.Renewals = append(req.Renewals, &pb.LeaseRenewal{Owner: item.lease.Owner, ExpectedLeaseUntil: item.lease.LeaseUntil})
	}
	reply, err := RenewLeases(ctx, nil, req)
	if err != nil {
		return err
	}
	for i, result := range reply.Results {
		lease := result.GetCurrent()
		if lease == nil || !lease.LeaseUntil.AsTime().After(items[i].lease.LeaseUntil.AsTime()) {
			return fmt.Errorf("lease %d did not advance", i)
		}
		items[i].lease = lease
	}
	return nil
}

func (l loadTrial) recoverOwner(ctx context.Context, item *loadObject) error {
	source := item.lease.Owner
	id := source.ObjectId + "-recover"
	if _, err := BeginTransfer(ctx, nil, &pb.BeginTransferRequest{ControllerTerm: l.term,
		Source: source, ObjectId: source.ObjectId, TargetWorkerId: "recovery-worker", TransitionId: id}); err != nil {
		return err
	}
	move, err := FenceTransfer(ctx, nil, &pb.FenceTransferRequest{ControllerTerm: l.term, Source: source,
		TransitionId: id, Authority: &pb.FenceTransferRequest_RequireExpiredLease{RequireExpiredLease: &emptypb.Empty{}}})
	if err != nil {
		return err
	}
	if err := FinishTransfer(ctx, nil, &pb.FinishTransferRequest{ControllerTerm: l.term,
		ActivatedOwner: move.Target.Owner, TransitionId: id}); err != nil {
		return err
	}
	item.lease = move.Target
	return nil
}

func TestPatroniRecoveryUnderLoad(t *testing.T) {
	l := newLoadTrial(t)
	f := l.f
	items := l.seed(6, 100000)
	primary := f.ready()
	leader := f.service(primary.node)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	admin, err := f.admin(ctx, primary.node)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	var sync string
	if err := admin.QueryRow(ctx, "SELECT application_name FROM pg_stat_replication WHERE sync_state = 'sync'").Scan(&sync); err != nil {
		t.Fatal(err)
	}

	writeRound := func() int {
		err := f.primaryWork(func(ctx context.Context) error {
			var group syncWait
			for i := range items {
				group.goWork(func() error {
					req := l.debit(items[i])
					reply, err := CommitExecution(ctx, nil, req)
					if err != nil {
						return err
					}
					if reply.AppliedRevision != items[i].revision+1 || !proto.Equal(reply.Outcome, req.Outcome) {
						return errors.New("unexpected new commit outcome")
					}
					items[i].revision++
					items[i].balance--
					return nil
				})
			}
			group.wg.Wait()
			return group.err
		})
		if err != nil {
			t.Fatalf("warm-up commit: %v", err)
		}
		return len(items)
	}
	before := 0
	for range 10 {
		before += writeRound()
	}
	refresh := func() {
		t.Helper()
		if err := f.primaryWork(func(ctx context.Context) error { return l.renew(ctx, items) }); err != nil {
			t.Fatal(err)
		}
	}
	refresh()

	// Block replication and ensure a batch of real application commits has
	// inserted receipts locally and is still waiting for synchronous COMMIT.
	var spare string
	for _, name := range []string{"pg1", "pg2", "pg3"} {
		if name != leader && name != sync {
			spare = name
		}
	}
	f.compose("stop", spare)
	defer f.compose("start", spare)
	f.ready()
	f.compose("pause", sync)
	paused := true
	defer func() {
		if paused {
			f.compose("unpause", sync)
		}
	}()
	calls, stop := context.WithCancel(ctx)
	defer stop()
	attempts := make([]*pb.CommitExecutionRequest, len(items))
	results := make(chan error, len(items))
	for i, item := range items {
		attempts[i] = l.debit(item)
		go func(req *pb.CommitExecutionRequest) {
			bound, err := f.manager.Bind(calls)
			if err == nil {
				_, err = CommitExecution(bound, nil, req)
			}
			results <- err
		}(attempts[i])
	}
	f.wait("concurrent writers in SyncRep", func(ctx context.Context) bool {
		var waiting int
		err := admin.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND query = 'commit'").Scan(&waiting)
		return err == nil && waiting == len(attempts)
	})
	start := time.Now()
	f.compose("kill", leader)
	defer f.compose("start", leader)
	f.compose("unpause", sync)
	paused = false
	f.compose("start", spare)
	for range attempts {
		select {
		case err := <-results:
			if !errors.Is(err, ErrUnconfirmed) {
				t.Fatalf("commit interrupted by failover returned %v", err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	next := f.ready()
	if next.timeline <= primary.timeline || next.node == primary.node {
		t.Fatal("expected a new primary on a newer timeline")
	}

	// The fault took longer than the old lease. Retire that generation and
	// retry each original request using the target's actual revision.
	recovered := make([]time.Duration, len(items))
	var group syncWait
	for i, req := range attempts {
		group.goWork(func() error {
			item := &items[i]
			return f.primaryWork(func(ctx context.Context) error {
				if err := l.recoverOwner(ctx, item); err != nil {
					return fmt.Errorf("recover owner: %w", err)
				}
				resolve := &pb.ResolveCommitRequest{Owner: req.Owner, Operation: req.Operation, ExpectedRevision: req.ExpectedRevision}
				observed, err := ResolveCommit(ctx, nil, resolve)
				if err != nil {
					return err
				}
				if got := observed.GetResolution().GetCompleted(); got != nil && !proto.Equal(got, req.Outcome) {
					return errors.New("recovered a different receipt")
				}
				load, err := LoadExecution(ctx, nil, &pb.LoadExecutionRequest{Owner: item.lease.Owner})
				if err != nil {
					return err
				}
				req.Owner, req.ExpectedRevision = item.lease.Owner, load.GetSnapshot().GetRevision()
				result, err := CommitExecution(ctx, nil, req)
				if err != nil {
					return err
				}
				if !proto.Equal(result.Outcome, req.Outcome) {
					return errors.New("same request ID changed outcome")
				}
				item.revision = req.ExpectedRevision
				if result.AppliedRevision != 0 {
					item.revision = result.AppliedRevision
				}
				item.balance--
				recovered[i] = time.Since(start)
				return nil
			})
		})
	}
	group.wait(t)
	maxRecovery := time.Duration(0)
	for _, elapsed := range recovered {
		maxRecovery = max(maxRecovery, elapsed)
	}

	verify := func(primary primaryIdentity) {
		t.Helper()
		conn, err := f.admin(ctx, primary.node)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(context.Background())
		for _, item := range items {
			if err := verifyLoadReceipts(ctx, conn, item, 11); err != nil {
				t.Fatal(err)
			}
		}
	}
	verify(next)
	restart := time.Now()
	f.compose("start", leader)
	f.compose("stop", "pg1", "pg2", "pg3", "etcd1", "etcd2", "etcd3")
	f.compose("start", "etcd1", "etcd2", "etcd3", "pg1", "pg2", "pg3")
	verify(f.ready())
	t.Logf("RECOVERY %s", resultJSON(map[string]any{"old_primary": leader, "new_primary": f.service(next.node),
		"old_timeline": primary.timeline, "new_timeline": next.timeline, "concurrent_writers": len(items),
		"confirmed_before": before, "interrupted_unconfirmed": len(attempts), "replayed": len(attempts),
		"receipts_verified": len(items) * 12, "first_confirmed_ms": float64(minDuration(recovered)) / float64(time.Millisecond),
		"last_confirmed_ms": float64(maxRecovery) / float64(time.Millisecond), "restart_and_verify_ms": time.Since(restart).Milliseconds()}))
}

type syncWait struct {
	wg  sync.WaitGroup
	mu  sync.Mutex
	err error
}

func (s *syncWait) goWork(work func() error) {
	s.wg.Go(func() {
		if err := work(); err != nil {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.err == nil {
				s.err = err
			}
		}
	})
}

func (s *syncWait) wait(t *testing.T) {
	t.Helper()
	s.wg.Wait()
	if s.err != nil {
		t.Fatal(s.err)
	}
}

func minDuration(values []time.Duration) time.Duration {
	minimum := values[0]
	for _, value := range values[1:] {
		minimum = min(minimum, value)
	}
	return minimum
}

func verifyLoadReceipts(ctx context.Context, conn *pgx.Conn, item loadObject, debits int) error {
	id := item.lease.Owner.ObjectId
	rows, err := conn.Query(ctx, `
		SELECT r.request_id, r.outcome FROM receipts r JOIN objects o ON o.id=r.object_id
		WHERE o.object_id=$1`, []byte(id))
	if err != nil {
		return err
	}
	defer rows.Close()
	want := map[string]int{"init": item.balance + debits}
	for i := range debits {
		want[fmt.Sprintf("pay-%d", i+2)] = item.balance + debits - i - 1
	}
	for rows.Next() {
		var requestID, data []byte
		if err := rows.Scan(&requestID, &data); err != nil {
			return err
		}
		var outcome pb.OperationResult
		expect, exists := want[string(requestID)]
		if err := proto.Unmarshal(data, &outcome); err != nil || !exists ||
			string(outcome.GetResult().GetUtf8()) != strconv.Itoa(expect) {
			return fmt.Errorf("incorrect receipt %s/%s", id, requestID)
		}
		delete(want, string(requestID))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(want) != 0 {
		return fmt.Errorf("%s is missing %d receipts", id, len(want))
	}
	var balance, epoch string
	err = conn.QueryRow(ctx, `
		SELECT convert_from(k.value,'UTF8'), o.epoch::text FROM object_kv k JOIN objects o ON o.id=k.object_id
		WHERE o.object_id=$1 AND k.key=convert_to('balance','UTF8')`, []byte(id)).Scan(&balance, &epoch)
	if err != nil || balance != strconv.Itoa(item.balance) || epoch != strconv.FormatUint(item.lease.Owner.Epoch, 10) {
		return fmt.Errorf("%s: balance %q, epoch %q, query error %v", id, balance, epoch, err)
	}
	return nil
}

func resultJSON(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return string(data)
}
