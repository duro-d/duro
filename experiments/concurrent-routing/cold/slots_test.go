package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The controlled server holds only the 64 owner lookups launched to fill the slots.
type heldCatalog struct {
	pb.UnimplementedPlacementServiceServer
	mu       sync.Mutex
	calls    map[string]int
	inflight int
	entered  chan string
	release  chan struct{}
}

func (c *heldCatalog) GetOwner(ctx context.Context, req *pb.GetOwnerRequest) (*pb.GetOwnerResponse, error) {
	c.mu.Lock()
	c.calls[req.ObjectId]++
	c.inflight++
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.inflight--; c.mu.Unlock() }()
	if req.ObjectId != "hot" && req.ObjectId != "extra" {
		select {
		case c.entered <- req.ObjectId:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return active(req.ObjectId, 1), nil
}

type slotResult struct {
	Held                                          int
	WarmHTTP, ColdHTTP, RetryHTTP                 int
	ColdCode                                      string
	HeldOK, ExtraLookupsBefore, ExtraLookupsAfter int
	ExtraEffectsBefore, ExtraEffectsAfter         int
	MeasuredEffects                               int
}

func TestOccupiedLookupSlots(t *testing.T) {
	const slots = 64
	source := &heldCatalog{calls: map[string]int{}, entered: make(chan string, slots), release: make(chan struct{})}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterPlacementServiceServer(server, source)
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var mu sync.Mutex
	effects := map[string]int{}
	worker := workerStub{invoke: func(_ context.Context, q *pb.InvokeObjectRequest) (*pb.InvokeObjectResponse, error) {
		if q.Owner.GetObjectId() != q.Operation.GetObjectId() || q.Owner.GetEpoch() != 1 || q.Owner.WorkerId != "w" {
			return nil, fmt.Errorf("wrong route %v", q.Owner)
		}
		mu.Lock()
		effects[q.Operation.ObjectId+"/"+q.Operation.RequestId]++
		mu.Unlock()
		return &pb.InvokeObjectResponse{Owner: q.Owner, Outcome: outcome(strconv.Quote(q.Operation.RequestId))}, nil
	}}
	h := New(Config{Token: "fixture"}, pb.NewPlacementServiceClient(conn), backendStub{worker: worker})
	if h.cfg.MaxLookups != slots || h.cfg.MaxRequests != 256 {
		t.Fatalf("limits: %+v", h.cfg)
	}
	gw := httptest.NewServer(h)
	defer gw.Close()
	var unblock sync.Once
	release := func() { unblock.Do(func() { close(source.release) }) }
	defer release()
	client := &http.Client{Transport: &http.Transport{}, Timeout: 8 * time.Second}
	defer client.CloseIdleConnections()
	invoke := func(obj, req string) (observation, error) {
		return (lane{Object: obj, server: gw, client: client}).invoke(req, time.Time{})
	}
	check := func(obj, req, code string) observation {
		t.Helper()
		r, err := invoke(obj, req)
		if err != nil || r.Code != code {
			t.Fatalf("%s/%s: %+v, %v", obj, req, r, err)
		}
		return r
	}
	check("hot", "prime", "OK")
	heldIDs := map[string]bool{}
	errs := make(chan error, slots)
	for i := range slots {
		obj := fmt.Sprintf("held%02d", i)
		heldIDs[obj] = true
		go func() {
			r, err := invoke(obj, obj)
			if err == nil && r.Code != "OK" {
				err = fmt.Errorf("%s: %+v", obj, r)
			}
			errs <- err
		}()
	}
	deadline := time.After(4 * time.Second)
	for range slots {
		select {
		case id := <-source.entered:
			if !heldIDs[id] {
				t.Fatalf("unexpected or repeated GetOwner %s", id)
			}
			delete(heldIDs, id)
		case <-deadline:
			t.Fatalf("lookups still missing: %v", heldIDs)
		}
	}
	var row slotResult
	row.WarmHTTP = check("hot", "under-pressure", "OK").Status
	refusal := check("extra", "retry-me", "OVERLOADED")
	row.ColdHTTP, row.ColdCode = refusal.Status, refusal.Code
	source.mu.Lock()
	row.Held = source.inflight
	row.ExtraLookupsBefore = source.calls["extra"]
	hotLookups := source.calls["hot"]
	source.mu.Unlock()
	mu.Lock()
	row.ExtraEffectsBefore = effects["extra/retry-me"]
	warmEffects := effects["hot/under-pressure"]
	mu.Unlock()
	if row.Held != slots || row.ExtraLookupsBefore != 0 || row.ExtraEffectsBefore != 0 || warmEffects != 1 || hotLookups != 1 {
		t.Fatalf("before releasing slots: %+v, hot effects=%d lookups=%d", row, warmEffects, hotLookups)
	}
	release()
	for range slots {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
		row.HeldOK++
	}
	row.RetryHTTP = check("extra", "retry-me", "OK").Status
	source.mu.Lock()
	row.ExtraLookupsAfter = source.calls["extra"]
	source.mu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	row.ExtraEffectsAfter = effects["extra/retry-me"]
	if effects["hot/prime"] != 1 {
		t.Fatalf("unexpected warmup effect: %v", effects)
	}
	delete(effects, "hot/prime")
	for i := range slots {
		key := fmt.Sprintf("held%02d/held%02d", i, i)
		if effects[key] != 1 {
			t.Fatalf("%s effects=%d", key, effects[key])
		}
	}
	for _, n := range effects {
		row.MeasuredEffects += n
	}
	if row.ExtraLookupsAfter != 1 || row.ExtraEffectsAfter != 1 || row.MeasuredEffects != slots+2 {
		t.Fatalf("after retry: %+v", row)
	}
	stream, err := os.Create(os.Getenv("SLOTS_OUTPUT"))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if err := json.NewEncoder(stream).Encode(row); err != nil {
		t.Fatal(err)
	}
}
