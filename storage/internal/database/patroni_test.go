package database

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

type patroniFixture struct {
	t       *testing.T
	manager *PrimaryManager
	project string
}

func (f patroniFixture) compose(args ...string) {
	f.t.Helper()
	prefix := []string{"compose", "-p", f.project, "-f", "../../compose.patroni.yaml"}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", append(prefix, args...)...).CombinedOutput()
	if err != nil {
		f.t.Fatalf("compose %v: %v\n%s", args, err, out)
	}
}

func (f patroniFixture) admin(ctx context.Context, node patroniNode) (*pgx.Conn, error) {
	config := f.manager.config.ConnConfig.Copy()
	config.Host, config.Port = node.host, node.port
	return pgx.ConnectConfig(ctx, config)
}

func (f patroniFixture) ready() primaryIdentity {
	f.t.Helper()
	var id primaryIdentity
	f.wait("confirmed primary", func(ctx context.Context) bool {
		var err error
		id, err = f.manager.discover(ctx)
		return err == nil && f.manager.Check(ctx) == nil
	})
	return id
}

func (f patroniFixture) wait(message string, check func(context.Context) bool) {
	f.t.Helper()
	end := time.Now().Add(60 * time.Second)
	for time.Now().Before(end) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		ok := check(ctx)
		cancel()
		if ok {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	f.t.Fatalf("timed out waiting for %s", message)
}

func (f patroniFixture) service(node patroniNode) string {
	for i, item := range f.manager.nodes {
		if item == node {
			return fmt.Sprintf("pg%d", i+1)
		}
	}
	f.t.Fatal("unknown lab node")
	return ""
}

func (f patroniFixture) primaryWork(work func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	bound, err := f.manager.Bind(ctx)
	if err != nil {
		return err
	}
	return work(bound)
}

func TestPatroniDurability(t *testing.T) {
	project := os.Getenv("DURO_STORAGE_TEST_PATRONI_PROJECT")
	if !strings.HasPrefix(project, "duro-storage-") {
		t.Skip("set DURO_STORAGE_TEST_PATRONI_PROJECT to the dedicated Compose lab")
	}
	manager, err := NewPrimaryManager(os.Getenv("DURO_STORAGE_DATABASE_URL"), os.Getenv("DURO_STORAGE_PATRONI_NODES"), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)
	f := patroniFixture{t: t, manager: manager, project: project}
	primary := f.ready()
	leader := f.service(primary.node)
	t.Logf("initial primary %s timeline %d", leader, primary.timeline)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin, err := f.admin(ctx, primary.node)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	var syncName string
	if err := admin.QueryRow(ctx, "SELECT application_name FROM pg_stat_replication WHERE sync_state = 'sync'").Scan(&syncName); err != nil {
		t.Fatal(err)
	}
	var asyncName string
	for _, n := range []string{"pg1", "pg2", "pg3"} {
		if n != leader && n != syncName {
			asyncName = n
		}
	}
	f.compose("stop", asyncName)
	defer f.compose("start", asyncName)

	// A stopped container can refuse connections immediately. Also simulate
	// an unavailable REST endpoint that accepts requests but never replies.
	blackhole := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer blackhole.Close()
	asyncIndex := int(asyncName[len(asyncName)-1] - '1')
	asyncNode := manager.nodes[asyncIndex]
	manager.nodes[asyncIndex].api = blackhole.URL
	health, cancelHealth := context.WithTimeout(ctx, 750*time.Millisecond)
	err = manager.Check(health)
	cancelHealth()
	if err != nil {
		t.Fatalf("readiness with one silent node: %v", err)
	}

	// Prepare a real object and a committed receipt with the silent node.
	id := fmt.Sprintf("patroni-%d", time.Now().UnixNano())
	op := &pb.CreateOperation{ObjectId: id, RequestId: "init", Type: "HAQuota", Version: "v1", Input: &pb.JsonValue{Utf8: []byte("null")}}
	var code *pb.CodeRef
	var owner *pb.Owner
	token := []byte(id)
	term := uint64(time.Now().UnixNano()) + (1 << 63)
	write, cancelWrite := context.WithTimeout(ctx, 1900*time.Millisecond)
	defer cancelWrite()
	bound, err := manager.Bind(write)
	if err != nil {
		t.Fatalf("bind with one silent node: %v", err)
	}
	err = func(ctx context.Context) error {
		if err := RegisterControllerTerm(ctx, nil, term); err != nil {
			return err
		}
		sum := shaForHA([]byte("export {}"))
		var err error
		code, err = RegisterPackage(ctx, nil, &pb.CodePackage{Bundle: []byte("export {}"), Manifest: &pb.CodeManifest{
			Code: &pb.CodeRef{Type: op.Type, Version: op.Version, Sha256: sum}, Runtime: "javascript-v8", Format: "esm",
		}})
		if err != nil {
			return err
		}
		res, err := ReserveCreate(ctx, nil, &pb.ReserveCreateRequest{ControllerTerm: term, Operation: op, TargetWorkerId: "ha-worker", ReservationToken: token})
		if err != nil {
			return err
		}
		owner = res.GetReservation().GetLease().GetOwner()
		_, err = CommitExecution(ctx, nil, &pb.CommitExecutionRequest{Owner: owner, Operation: wrapCreate(op),
			Code: code, ExpectedRevision: 1, ReservationToken: token, Changes: []*pb.KeyChange{{Key: "balance", Value: &pb.JsonValue{Utf8: []byte("10")}}},
			Outcome: haResult("10")})
		return err
	}(bound)
	if err != nil {
		t.Fatalf("write with one silent node: %v", err)
	}
	read, cancelRead := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancelRead()
	bound, err = manager.Bind(read)
	if err != nil {
		t.Fatalf("bind for read with one silent node: %v", err)
	}
	snapshot, err := ReadObject(bound, nil, id)
	if err != nil || string(snapshot.GetKv()["balance"].GetUtf8()) != "10" {
		t.Fatalf("read with one silent node: %v", err)
	}
	manager.nodes[asyncIndex] = asyncNode
	t.Log("readiness, commit and read succeeded with one silent Patroni node")

	// Pause the only synchronous standby, then cancel a writer in SyncRep.
	f.compose("pause", syncName)
	syncPaused := true
	defer func() {
		if syncPaused {
			f.compose("unpause", syncName)
		}
	}()
	pay := &pb.LookupOperationRequest{Operation: &pb.LookupOperationRequest_Invoke{Invoke: &pb.InvokeOperation{
		ObjectId: id, RequestId: "pay", Method: "debit", Argument: &pb.JsonValue{Utf8: []byte("3")},
	}}}
	commit := &pb.CommitExecutionRequest{Owner: owner, Operation: pay, Code: code, ExpectedRevision: 2,
		Changes: []*pb.KeyChange{{Key: "balance", Value: &pb.JsonValue{Utf8: []byte("7")}}},
		Outcome: haResult("7")}
	writeResult := make(chan error, 1)
	go func() {
		writeResult <- f.primaryWork(func(ctx context.Context) error {
			_, err := CommitExecution(ctx, nil, commit)
			return err
		})
	}()
	waitForSyncRep := func(ctx context.Context) bool {
		var canceled bool
		err := admin.QueryRow(ctx, `SELECT coalesce((SELECT pg_cancel_backend(pid)
			FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND query = 'commit' LIMIT 1), false)`).Scan(&canceled)
		return err == nil && canceled
	}
	f.wait("writer waiting for synchronous replication", waitForSyncRep)
	if err := <-writeResult; !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("canceled commit: %v", err)
	}
	var localReceipt bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM receipts r JOIN objects o ON o.id=r.object_id
		WHERE o.object_id=$1 AND r.request_id=convert_to('pay','UTF8'))`, []byte(id)).Scan(&localReceipt); err != nil || !localReceipt {
		t.Fatalf("canceled wait did not leave the intended locally visible receipt: %v", err)
	}
	resolve := &pb.ResolveCommitRequest{Owner: owner, Operation: pay, ExpectedRevision: 2}
	err = f.primaryWork(func(ctx context.Context) error {
		_, err := ResolveCommit(ctx, nil, resolve)
		return err
	})
	if !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("local receipt should remain unconfirmed: %v", err)
	}
	t.Log("cancellation left a local receipt; commit and resolution both returned unconfirmed")

	f.compose("unpause", syncName)
	syncPaused = false
	f.ready()
	if err := f.primaryWork(func(ctx context.Context) error {
		got, err := ResolveCommit(ctx, nil, resolve)
		if err == nil && !proto.Equal(got.GetResolution().GetCompleted(), commit.Outcome) {
			return errors.New("receipt changed after replication recovered")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Interrupt on the precise boundary after the old snapshot has been read.
	pauseSnapshot := func(ctx context.Context) (<-chan error, func()) {
		t.Helper()
		entered, release := make(chan struct{}), make(chan struct{})
		result := make(chan error, 1)
		go func() {
			bound, err := manager.Bind(ctx)
			if err == nil {
				err = beginStorageTx(bound, nil, pgx.TxOptions{}, func(tx pgx.Tx) error {
					var value string
					err := tx.QueryRow(bound, `SELECT convert_from(value,'UTF8') FROM object_kv
					WHERE object_id=(SELECT id FROM objects WHERE object_id=$1) AND key=convert_to('balance','UTF8')`, []byte(id)).Scan(&value)
					if err != nil {
						return err
					}
					if value != "7" {
						return fmt.Errorf("old snapshot: %s", value)
					}
					close(entered)
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
			}
			result <- err
		}()
		select {
		case <-entered:
		case err := <-result:
			t.Fatalf("snapshot did not reach pause: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("snapshot pause timed out")
		}
		return result, func() { close(release) }
	}

	// Simulate exiting the promotion wait without opening the read barrier.
	result := func() <-chan error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		result, _ := pauseSnapshot(ctx)
		return result
	}()
	select {
	case err := <-result:
		if !errors.Is(err, ErrUnconfirmed) {
			t.Fatalf("aborted promotion wait: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("aborted promotion wait left the snapshot blocked")
	}
	t.Log("aborting the promotion wait released the paused read without confirmation")

	snapshotCtx, cancelSnapshot := context.WithCancel(ctx)
	defer cancelSnapshot()
	readResult, release := pauseSnapshot(snapshotCtx)
	f.compose("kill", leader)
	defer f.compose("start", leader)
	f.wait("standby promoted on a newer timeline", func(ctx context.Context) bool {
		next, err := manager.discover(ctx)
		return err == nil && next.timeline > primary.timeline && next.node != primary.node
	})
	release()
	if err := <-readResult; !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("old snapshot confirmed after promotion: %v", err)
	}
	f.compose("start", asyncName)
	next := f.ready()
	t.Logf("new primary %s timeline %d rejected the old snapshot", f.service(next.node), next.timeline)
	if err := f.primaryWork(func(ctx context.Context) error {
		kv, err := ReadObject(ctx, nil, id)
		if err != nil {
			return err
		}
		if string(kv.GetKv()["balance"].GetUtf8()) != "7" {
			return errors.New("confirmed balance did not survive promotion")
		}
		result, err := ResolveCommit(ctx, nil, resolve)
		if err == nil && !proto.Equal(result.GetResolution().GetCompleted(), commit.Outcome) {
			return errors.New("confirmed receipt did not survive promotion")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func haResult(raw string) *pb.OperationResult {
	return &pb.OperationResult{Outcome: &pb.OperationResult_Result{Result: &pb.JsonValue{Utf8: []byte(raw)}}}
}

func shaForHA(raw []byte) []byte {
	sum := sha256.Sum256(raw)
	return sum[:]
}
