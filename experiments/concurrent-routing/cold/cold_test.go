package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

type catalog struct {
	pb.UnimplementedPlacementServiceServer
	mu           sync.Mutex
	delay        time.Duration
	calls        map[string]int
	active, peak map[string]int
}

func (c *catalog) GetOwner(ctx context.Context, req *pb.GetOwnerRequest) (*pb.GetOwnerResponse, error) {
	gw := metadata.ValueFromIncomingContext(ctx, "gateway")[0]
	c.mu.Lock()
	c.calls[gw+"/"+req.ObjectId]++
	c.active[gw]++
	c.peak[gw] = max(c.peak[gw], c.active[gw])
	delay := c.delay
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.active[gw]--
		c.mu.Unlock()
	}()
	if delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	return active(req.ObjectId, 1), nil
}

// Each handler tags its RPCs so the server can count calls by (gateway, object).
type taggedClient struct {
	pb.PlacementServiceClient
	gw string
}

func (c taggedClient) GetOwner(ctx context.Context, r *pb.GetOwnerRequest, opts ...grpc.CallOption) (*pb.GetOwnerResponse, error) {
	return c.PlacementServiceClient.GetOwner(metadata.AppendToOutgoingContext(ctx, "gateway", c.gw), r, opts...)
}

type scenario struct {
	Gateways, Objects, DelayMS, Size, MaxLookups int
	Warm                                         bool
}

type lane struct {
	Number, Gateway int
	Object          string
	server          *httptest.Server
	client          *http.Client
}

type observation struct {
	Lane, Gateway                   int
	Object, Request                 string
	Status                          int
	Code                            string
	StartNS, ConnWaitNS, DurationNS int64
	Reused                          bool
	Applied                         int
}

func (l lane) invoke(requestID string, released time.Time) (observation, error) {
	row := observation{Lane: l.Number, Gateway: l.Gateway, Object: l.Object, Request: requestID}
	body := fmt.Sprintf(`{"object_id":%q,"request_id":%q,"method":"inc","argument":1}`, l.Object, requestID)
	req, err := http.NewRequest(http.MethodPost, l.server.URL+"/v1/invoke", strings.NewReader(body))
	if err != nil {
		return row, err
	}
	req.Header.Set("Authorization", "Bearer fixture")
	var connectionStart time.Time
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { connectionStart = time.Now() },
		GotConn: func(info httptrace.GotConnInfo) {
			row.ConnWaitNS = time.Since(connectionStart).Nanoseconds()
			row.Reused = info.Reused
		},
	}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	start := time.Now()
	if !released.IsZero() {
		row.StartNS = start.Sub(released).Nanoseconds()
	}
	resp, err := l.client.Do(req)
	if err != nil {
		return row, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	row.DurationNS = time.Since(start).Nanoseconds()
	if err != nil {
		return row, err
	}
	var reply struct {
		Result *string
		Code   string
	}
	if err := json.Unmarshal(payload, &reply); err != nil {
		return row, err
	}
	row.Status = resp.StatusCode
	switch {
	case row.Status == http.StatusOK && reply.Result != nil && *reply.Result == requestID:
		row.Code = "OK"
	case row.Status == http.StatusServiceUnavailable && reply.Code == "OVERLOADED":
		row.Code = reply.Code
	default:
		return row, fmt.Errorf("unexpected HTTP %d: %s", row.Status, payload)
	}
	return row, nil
}

type sample struct {
	scenario
	Seed         int64
	Hits, Misses uint64
	Calls, Peak  map[string]int
	Responses    []observation
}

func measureBurst(t *testing.T, cfg scenario, seed int64) sample {
	t.Helper()
	store := &catalog{calls: map[string]int{}, active: map[string]int{}, peak: map[string]int{}}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer()
	pb.RegisterPlacementServiceServer(rpc, store)
	go rpc.Serve(listener)
	t.Cleanup(rpc.Stop)

	var effectsMu sync.Mutex
	effects := map[string]int{}
	worker := workerStub{invoke: func(_ context.Context, req *pb.InvokeObjectRequest) (*pb.InvokeObjectResponse, error) {
		op := req.Operation
		if req.Owner.ObjectId != op.ObjectId || req.Owner.Epoch != 1 || req.Owner.WorkerId != "w" || op.Method != "inc" || string(op.Argument.Utf8) != "1" {
			return nil, fmt.Errorf("unexpected worker request %v", req)
		}
		effectsMu.Lock()
		effects[op.ObjectId+"/"+op.RequestId]++
		effectsMu.Unlock()
		return &pb.InvokeObjectResponse{Owner: req.Owner, Outcome: outcome(strconv.Quote(op.RequestId))}, nil
	}}
	servers := make([]*httptest.Server, cfg.Gateways)
	handlers := make([]*Handler, cfg.Gateways)
	for i := range servers {
		conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		client := taggedClient{pb.NewPlacementServiceClient(conn), strconv.Itoa(i)}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err = client.GetOwner(ctx, &pb.GetOwnerRequest{ObjectId: "transport-probe"})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		settings := Config{Token: "fixture"}
		if cfg.MaxLookups == 4 {
			settings.MaxLookups = 4
		}
		handlers[i] = New(settings, client, backendStub{worker: worker})
		if handlers[i].cfg.MaxLookups != cfg.MaxLookups || handlers[i].cfg.MaxRequests != 256 {
			t.Fatalf("unexpected gateway limits")
		}
		servers[i] = httptest.NewServer(handlers[i])
		t.Cleanup(servers[i].Close)
	}
	lanes := make([]lane, cfg.Size)
	primed := map[string]bool{}
	for i := range lanes {
		obj := i % cfg.Objects
		gw := (obj + i/cfg.Objects) % cfg.Gateways
		l := lane{i, gw, fmt.Sprintf("o%02d", obj), servers[gw], &http.Client{Transport: &http.Transport{}, Timeout: 8 * time.Second}}
		t.Cleanup(l.client.CloseIdleConnections)
		lanes[i] = l
		// Prime TCP on every lane without touching the route cache.
		resp, err := l.client.Get(servers[gw].URL + "/v1/invoke")
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("HTTP probe: %d %v", resp.StatusCode, err)
		}
		key := fmt.Sprintf("%d/%s", gw, l.Object)
		if cfg.Warm && !primed[key] {
			row, err := l.invoke(fmt.Sprintf("prime%d", i), time.Time{})
			if err != nil || row.Code != "OK" {
				t.Fatalf("cache prime: %+v %v", row, err)
			}
			primed[key] = true
		}
	}
	store.mu.Lock()
	store.calls, store.peak = map[string]int{}, map[string]int{}
	store.delay = time.Duration(cfg.DelayMS) * time.Millisecond
	store.mu.Unlock()
	effectsMu.Lock()
	clear(effects)
	effectsMu.Unlock()
	before := make([]CacheStats, len(handlers))
	for i, h := range handlers {
		before[i] = h.Stats()
	}
	data := sample{scenario: cfg, Seed: seed, Responses: make([]observation, cfg.Size)}
	errors := make([]error, cfg.Size)
	start := make(chan struct{})
	var released time.Time
	var ready, done sync.WaitGroup
	ready.Add(len(lanes))
	done.Add(len(lanes))
	for i, l := range lanes {
		go func() {
			defer done.Done()
			id := fmt.Sprintf("r%02d", i)
			ready.Done()
			<-start
			data.Responses[i], errors[i] = l.invoke(id, released)
		}()
	}
	ready.Wait()
	released = time.Now()
	close(start)
	done.Wait()
	store.mu.Lock()
	defer store.mu.Unlock()
	data.Calls, data.Peak = store.calls, store.peak
	effectsMu.Lock()
	defer effectsMu.Unlock()
	accepted := 0
	for i := range data.Responses {
		r := &data.Responses[i]
		if errors[i] != nil {
			t.Fatalf("lane %d: %v", i, errors[i])
		}
		if !r.Reused {
			t.Fatalf("client %d received a new TCP connection in burst", i)
		}
		r.Applied = effects[r.Object+"/"+r.Request]
		want := 0
		if r.Code == "OK" {
			accepted++
			want = 1
			if !cfg.Warm && data.Calls[fmt.Sprintf("%d/%s", r.Gateway, r.Object)] != 1 {
				t.Fatalf("missing/repeated lookup: %+v", r)
			}
		}
		if r.Applied != want {
			t.Fatalf("effect: %+v", r)
		}
	}
	if len(effects) != accepted {
		t.Fatalf("unexpected object or request ID: %v", effects)
	}
	for i, h := range handlers {
		s := h.Stats()
		data.Hits += s.Hits - before[i].Hits
		data.Misses += s.Misses - before[i].Misses
	}
	if data.Hits+data.Misses != uint64(cfg.Size) {
		t.Fatalf("unexpected resolver stats: %+v", data)
	}
	if (cfg.Warm || cfg.Objects <= cfg.MaxLookups) && accepted != cfg.Size {
		t.Fatalf("expected all requests to succeed: %+v", data)
	}
	if cfg.Warm && (data.Misses != 0 || len(data.Calls) != 0) {
		t.Fatalf("expected cache hits: %+v", data)
	}
	for gw, peak := range data.Peak {
		if peak > cfg.MaxLookups {
			t.Fatalf("gateway %s peak %d", gw, peak)
		}
	}
	for pair, count := range data.Calls {
		if count != 1 {
			t.Fatalf("repeated GetOwner for %s: %d", pair, count)
		}
	}
	return data
}

func TestColdLookupExperiment(t *testing.T) {
	seed, err := strconv.ParseInt(os.Getenv("COLD_SEED"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	out, err := os.Create(os.Getenv("COLD_OUTPUT"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	var cases []scenario
	for _, g := range []int{1, 2, 4} {
		for _, n := range []int{1, 4, 32} {
			for _, d := range []int{0, 5, 20} {
				for _, warm := range []bool{false, true} {
					cases = append(cases, scenario{g, n, d, 32, 4, warm})
				}
			}
		}
	}
	for _, warm := range []bool{false, true} {
		cases = append(cases, scenario{1, 96, 20, 96, 64, warm})
	}
	rng := rand.New(rand.NewSource(seed))
	rng.Shuffle(len(cases), func(i, j int) { cases[i], cases[j] = cases[j], cases[i] })
	for _, c := range cases {
		name := fmt.Sprintf("gw%d-obj%d-%dms-warm%t", c.Gateways, c.Objects, c.DelayMS, c.Warm)
		t.Run(name, func(t *testing.T) {
			if err := json.NewEncoder(out).Encode(measureBurst(t, c, seed)); err != nil {
				t.Fatal(err)
			}
		})
	}
}
