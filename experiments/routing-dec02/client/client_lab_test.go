package sdk_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/routing/internal/gateway"
	"github.com/duro-d/duro/routing/internal/teststand"
	"github.com/duro-d/duro/routing/sdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// Directory for a single known worker. Admission, receipts and KV belong to World.
var labToken = rand.Text()

type directory struct {
	worker pb.WorkerServiceClient
	state  pb.PlacementServiceClient
	serial atomic.Uint32
}

func (d *directory) Worker(context.Context, string) (pb.WorkerServiceClient, error) {
	return d.worker, nil
}
func (d *directory) Candidate(context.Context, string) (string, error) { return "fixture", nil }
func (d *directory) Create(ctx context.Context, op *pb.CreateOperation) (*pb.ReserveCreateResponse, error) {
	return d.state.ReserveCreate(ctx, &pb.ReserveCreateRequest{ControllerTerm: 1, Operation: op, TargetWorkerId: "fixture", ReservationToken: []byte(fmt.Sprint(d.serial.Add(1)))})
}

type lab struct {
	*testing.T
	world   *teststand.World
	handler *gateway.Handler
	server  *httptest.Server
	client  *sdk.Client
	seen    atomic.Int32
}

func newClient(t *testing.T, endpoints ...string) *sdk.Client {
	t.Helper()
	c, err := sdk.NewClient(endpoints, labToken)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func newLab(t *testing.T) *lab {
	t.Helper()
	l := &lab{T: t, world: teststand.New(time.Minute)}
	listener := bufconn.Listen(4 << 20)
	rpc := grpc.NewServer()
	pb.RegisterPlacementServiceServer(rpc, l.world)
	pb.RegisterWorkerServiceServer(rpc, l.world.Worker("fixture"))
	go rpc.Serve(listener)
	t.Cleanup(func() { rpc.Stop(); listener.Close() })
	conn, err := grpc.NewClient("passthrough:///lab", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	state := pb.NewPlacementServiceClient(conn)
	if _, err := state.RegisterControllerTerm(t.Context(), &pb.RegisterControllerTermRequest{ControllerTerm: 1}); err != nil {
		t.Fatal(err)
	}
	l.handler = gateway.New(gateway.Config{Token: labToken, OnRequest: func(gateway.Event) { l.seen.Add(1) }}, state, &directory{worker: pb.NewWorkerServiceClient(conn), state: state})
	l.server = httptest.NewServer(l.handler)
	t.Cleanup(l.server.Close)
	l.client = newClient(t, l.server.URL)
	return l
}
func fixture(t *testing.T) (sdk.Manifest, []byte) {
	t.Helper()
	bundle, err := os.ReadFile("../e2e/fixtures/quota.js")
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(bundle)
	return sdk.Manifest{Type: "Quota", Version: "v1", Runtime: "javascript-v8", Format: "esm", Methods: []string{"spend", "getRemaining"}, SHA256: hex.EncodeToString(h[:])}, bundle
}
func (l *lab) register() {
	l.Helper()
	m, b := fixture(l.T)
	r, err := l.client.RegisterType(l.Context(), m, b)
	if err != nil || r.Type != m.Type || r.Version != m.Version || r.SHA256 != m.SHA256 {
		l.Fatalf("registration %+v, %v", r, err)
	}
}
func (l *lab) create(obj, id, input string) *sdk.Mutation {
	l.Helper()
	m, err := l.client.PrepareCreate(sdk.CreateRequest{ObjectID: obj, Type: "Quota", Version: "v1", RequestID: id, Input: json.RawMessage(input)})
	if err != nil {
		l.Fatal(err)
	}
	return m
}
func (l *lab) invoke(c *sdk.Client, obj, method, id, arg string) *sdk.Mutation {
	l.Helper()
	m, err := c.PrepareInvoke(sdk.InvokeRequest{ObjectID: obj, Method: method, RequestID: id, Argument: json.RawMessage(arg)})
	if err != nil {
		l.Fatal(err)
	}
	return m
}
func (l *lab) expectResult(m *sdk.Mutation, expected string) {
	l.Helper()
	res, err := m.Do(l.Context())
	if err != nil || string(res.Result) != expected {
		l.Fatalf("result %s, error %v (want %s)", res.Result, err, expected)
	}
}
func checkError(t *testing.T, err error, status int, code, id string, unknown bool) *sdk.Error {
	t.Helper()
	var failure *sdk.Error
	if !errors.As(err, &failure) || failure.Code != code || failure.StatusCode != status || failure.RequestID != id || failure.UnknownOutcome != unknown {
		t.Fatalf("error %+v; want HTTP %d %q unknown=%t with original ID", failure, status, code, unknown)
	}
	return failure
}
func (l *lab) expectError(m *sdk.Mutation, status int, code string, unknown bool) *sdk.Error {
	l.Helper()
	_, err := m.Do(l.Context())
	return checkError(l.T, err, status, code, m.RequestID(), unknown)
}
func (l *lab) remaining(obj, expected string) {
	l.Helper()
	kv, err := l.client.Read(l.Context(), obj)
	if err != nil || string(kv["remaining"]) != expected {
		l.Fatalf("read %q, err %v (want %s)", kv["remaining"], err, expected)
	}
}

func TestClientLabRegistration(t *testing.T) {
	l := newLab(t)
	l.register()
	l.register()
	m, b := fixture(t)
	altered := append(slices.Clone(b), '\n')
	h := sha256.Sum256(altered)
	_, err := l.client.RegisterType(t.Context(), m, altered)
	checkError(t, err, 400, "INVALID_ARGUMENT", "", false)
	m.SHA256 = hex.EncodeToString(h[:])
	_, err = l.client.RegisterType(t.Context(), m, altered)
	checkError(t, err, 409, "CODE_VERSION_CONFLICT", "", false)
	t.Log("identical package twice: OK; changed bytes, old digest: 400; valid different digest, same version: 409 CODE_VERSION_CONFLICT")
	// The integration fixture accepts only two type families and has no V8.
	m.Type = "TeamCounter"
	_, err = l.client.RegisterType(t.Context(), m, altered)
	checkError(t, err, 400, "INVALID_ARGUMENT", "", false)
	m.Type = "Quota"
	m.Version = "no-exports"
	b = []byte("export const value = 42;")
	h = sha256.Sum256(b)
	m.SHA256 = hex.EncodeToString(h[:])
	if _, err := l.client.RegisterType(t.Context(), m, b); err != nil {
		t.Fatal(err)
	}
	t.Log("teststand permits Quota package with no init/methods exports; a new type with actual quota.js gives 400")
}

func TestClientLabReplayIdentity(t *testing.T) {
	l := newLab(t)
	l.register()
	obj := "quota/юг #1"
	l.expectResult(l.create(obj, "common", `{"limit":10}`), "null")
	desc, err := l.client.Describe(t.Context(), obj)
	if err != nil || desc.ObjectID != obj || desc.Type != "Quota" || desc.Version != "v1" || !slices.Equal(desc.Methods, []string{"spend", "getRemaining"}) {
		t.Fatalf("describe %+v %v", desc, err)
	}
	l.expectResult(l.create(obj, "common", `{"limit":1e1}`), "null")
	l.expectError(l.create(obj, "common", `{"limit":11}`), 409, "REQUEST_ID_CONFLICT", false)
	l.expectError(l.create(obj, "new-create", `{"limit":10}`), 409, "OBJECT_ALREADY_EXISTS", false)
	l.expectError(l.invoke(l.client, obj, "spend", "common", `{"amount":3}`), 409, "REQUEST_ID_CONFLICT", false)
	for _, obj := range []string{obj, "other"} {
		if obj == "other" {
			l.expectResult(l.create(obj, "common", `{"limit":10}`), "null")
		}
		l.expectResult(l.invoke(l.client, obj, "spend", "spend", `{"amount":3,"tag":[1,2]}`), `{"remaining":7}`)
		l.expectResult(l.invoke(l.client, obj, "spend", "spend", `{"tag":[1.0,2],"amount":3e0}`), `{"remaining":7}`)
		l.expectError(l.invoke(l.client, obj, "spend", "spend", `{"amount":3,"tag":[2,1]}`), 409, "REQUEST_ID_CONFLICT", false)
		l.remaining(obj, "7")
	}
	t.Log("create(10) == create(1e1); cross-kind reuse: REQUEST_ID_CONFLICT; fresh create: OBJECT_ALREADY_EXISTS; each object 10 -> 7; field order/numeric spelling replay, reordered array conflicts")
}

func TestClientLabRejectedInit(t *testing.T) {
	l := newLab(t)
	l.register()
	obj := "declined"
	reject := l.create(obj, "reject", `{"limit":-1}`)
	msg := l.expectError(reject, 422, "DOMAIN_REJECTED", false).Message
	_, err := l.client.Read(t.Context(), obj)
	checkError(t, err, 404, "NOT_FOUND", "", false)
	_, err = l.client.Describe(t.Context(), obj)
	checkError(t, err, 404, "NOT_FOUND", "", false)
	l.expectError(l.invoke(l.client, obj, "getRemaining", "reject", "null"), 409, "REQUEST_ID_CONFLICT", false)
	l.expectError(l.create(obj, "reject", `{"limit":5}`), 409, "REQUEST_ID_CONFLICT", false)
	l.expectResult(l.create(obj, "accepted", `{"limit":5}`), "null")
	if got := l.expectError(reject, 422, "DOMAIN_REJECTED", false).Message; got != msg {
		t.Fatalf("replayed rejection changed %q -> %q", msg, got)
	}
	l.remaining(obj, "5")
	t.Logf("init rejection %q survives later create; invisible to read/describe until successful init; changed input/same ID conflicts before the object exists", msg)
}

func TestClientLabLostReplies(t *testing.T) {
	l := newLab(t)
	l.register()
	l.expectResult(l.create("q", "init", `{"limit":10}`), "null")
	var lost atomic.Int32
	denied := gateway.New(gateway.Config{Token: rand.Text()}, nil, nil)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if lost.Load() >= 3 {
			denied.ServeHTTP(w, r)
			return
		}
		recorded := httptest.NewRecorder()
		l.handler.ServeHTTP(recorded, r)
		if recorded.Code != 200 {
			t.Errorf("before drop got %d: %s", recorded.Code, recorded.Body)
		}
		lost.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	}))
	t.Cleanup(s.Close)
	m := l.invoke(newClient(t, s.URL), "q", "spend", "", `{"amount":3}`)
	saved := m.RequestID()
	if decoded, err := hex.DecodeString(saved); err != nil || len(decoded) != 16 {
		t.Fatal("generated ID is not a 128-bit hex key")
	}
	l.expectError(m, 0, "", true)
	if lost.Load() != 3 {
		t.Fatalf("lost %d replies", lost.Load())
	}
	l.remaining("q", "7")
	l.expectError(m, 401, "UNAUTHORIZED", false)
	t.Log("a fresh Do on the same mutation after unknown=true gets 401 unknown=false although the first Do committed")
	// Reconstruct from the saved ID and original parameters, as after a restart.
	l.expectResult(l.invoke(newClient(t, l.server.URL), "q", "spend", saved, `{"amount":3}`), `{"remaining":7}`)
	l.expectResult(l.invoke(l.client, "q", "spend", "", `{"amount":3}`), `{"remaining":4}`)
	t.Log("three 200 replies suppressed after handler completion: SDK status=0, code empty, original generated ID, unknown=true; same ID replays 7; new ID spends again -> 4")
}

func TestClientLabReadWithWorkerUnavailable(t *testing.T) {
	l := newLab(t)
	l.register()
	l.expectResult(l.create("q", "init", `{"limit":10}`), "null")
	snapshot := l.invoke(l.client, "q", "getRemaining", "snapshot", "null")
	l.expectResult(snapshot, `{"remaining":10}`)
	l.expectResult(l.invoke(l.client, "q", "spend", "spend", `{"amount":3}`), `{"remaining":7}`)
	if err := l.world.SetFault("worker-down", "fixture", 30); err != nil {
		t.Fatal(err)
	}
	l.remaining("q", "7")
	d, err := l.client.Describe(t.Context(), "q")
	if err != nil || d.Version != "v1" {
		t.Fatalf("metadata %+v, %v", d, err)
	}
	l.expectError(snapshot, 503, "UNAVAILABLE", true)
	if err := l.world.SetFault("worker-down", "fixture", 0); err != nil {
		t.Fatal(err)
	}
	l.expectResult(snapshot, `{"remaining":10}`)
	l.expectResult(l.invoke(l.client, "q", "getRemaining", "fresh", "null"), `{"remaining":7}`)
	t.Log("worker down: read 7, describe v1, repeat of previously committed getRemaining -> 503 UNAVAILABLE/unknown; worker restored: old ID returns 10, fresh ID returns 7")
}

func raw(t *testing.T, server, op, body string) (int, map[string]json.RawMessage, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server+"/v1/"+op, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+labToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var obj map[string]json.RawMessage
	if err = json.NewDecoder(resp.Body).Decode(&obj); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, obj, resp.Header
}

func TestClientLabHTTPLimitsAndEnvelope(t *testing.T) {
	l := newLab(t)
	l.register()
	l.expectResult(l.create("q", "init", `{"limit":10}`), "null")
	req := sdk.InvokeRequest{ObjectID: "q", Method: "getRemaining", RequestID: "edge", Argument: json.RawMessage(`""`)}
	empty, _ := json.Marshal(req)
	req.Argument = json.RawMessage(`"` + strings.Repeat("x", 65536-len(empty)) + `"`)
	atLimit, err := json.Marshal(req)
	if err != nil || len(atLimit) != 65536 {
		t.Fatalf("request len %d, %v", len(atLimit), err)
	}
	status, body, header := raw(t, l.server.URL, "invoke", string(atLimit))
	if status != 200 || string(body["result"]) != `{"remaining":10}` || len(body) != 1 || header.Get("Duro-Request-Id") != "" || header.Get("X-Request-Id") != "" {
		t.Fatalf("boundary response %d %+v %+v", status, body, header)
	}
	m, err := l.client.PrepareInvoke(req)
	if err != nil {
		t.Fatal(err)
	}
	l.expectResult(m, `{"remaining":10}`)
	req.Argument = json.RawMessage(`"y` + string(req.Argument[1:]))
	n := l.seen.Load()
	_, err = l.client.PrepareInvoke(req)
	checkError(t, err, 413, "LIMIT_EXCEEDED", "edge", false)
	if l.seen.Load() != n {
		t.Fatal("SDK sent an oversized request")
	}
	status, body, _ = raw(t, l.server.URL, "invoke", " "+string(atLimit))
	if status != 413 || string(body["code"]) != `"LIMIT_EXCEEDED"` {
		t.Fatalf("65537 bytes: %d %v", status, body)
	}
	for _, data := range []string{`{"object_id":"q","method":"getRemaining","argument":null}`, `{"object_id":"q","method":"getRemaining","request_id":"r"}`, `{"object_id":"q","method":"getRemaining","argument":null,"request_id":"r","extra":0}`} {
		status, body, _ := raw(t, l.server.URL, "invoke", data)
		if status != 400 || string(body["code"]) != `"INVALID_ARGUMENT"` {
			t.Fatalf("bad envelope: %d %v", status, body)
		}
	}
	t.Log("65536 B full JSON accepted by SDK + gateway; 65537 B -> SDK local 413 and HTTP 413; missing request_id/argument or extra field -> 400; invoke response has only result, no request_id header")
}

func TestClientLabFourEndpoints(t *testing.T) {
	l := newLab(t)
	l.register()
	l.expectResult(l.create("q", "init", `{"limit":10}`), "null")
	if err := l.world.SetFault("overloaded", "fixture", 6); err != nil {
		t.Fatal(err)
	}
	var visits [4]atomic.Int32
	var urls []string
	for i := range visits {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { visits[i].Add(1); l.handler.ServeHTTP(w, r) }))
		urls = append(urls, s.URL)
		t.Cleanup(s.Close)
	}
	m := l.invoke(newClient(t, urls...), "q", "spend", "saved", `{"amount":3}`)
	for range 2 {
		l.expectError(m, 503, "OVERLOADED", false)
	}
	counts := []int32{visits[0].Load(), visits[1].Load(), visits[2].Load(), visits[3].Load()}
	if !slices.Equal(counts, []int32{2, 2, 2, 0}) {
		t.Fatal(counts)
	}
	l.remaining("q", "10")
	l.expectResult(l.invoke(newClient(t, urls[3]), "q", "spend", "saved", `{"amount":3}`), `{"remaining":7}`)
	t.Logf("two exhausted Do calls on four URLs: visits=%v; 503 OVERLOADED, unknown=false, remaining=10. New client starting at fourth URL, same ID: remaining=7", counts)
}

func TestClientLabWorkerFailures(t *testing.T) {
	for _, tc := range []struct {
		fault, code      string
		status, attempts int
		unknown          bool
	}{
		{"execution-timeout", "EXECUTION_TIMEOUT", 504, 1, false},
		{"overloaded", "OVERLOADED", 503, 3, false},
		{"precommit", "UNAVAILABLE", 503, 3, true},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			l := newLab(t)
			l.register()
			l.expectResult(l.create("q", "init", `{"limit":10}`), "null")
			if err := l.world.SetFault(tc.fault, "fixture", tc.attempts); err != nil {
				t.Fatal(err)
			}
			m := l.invoke(l.client, "q", "spend", "saved", `{"amount":3}`)
			start := l.seen.Load()
			l.expectError(m, tc.status, tc.code, tc.unknown)
			if got := int(l.seen.Load() - start); got != tc.attempts {
				t.Fatalf("attempts=%d", got)
			}
			l.remaining("q", "10")
			l.expectResult(m, `{"remaining":7}`)
			t.Logf("%d %s, attempts=%d unknown=%t; read=10; resume -> 7", tc.status, tc.code, tc.attempts, tc.unknown)
		})
	}
}
