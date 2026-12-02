package gateway

import (
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	p "github.com/duro-d/duro/routing/internal/placement"
	"google.golang.org/grpc/codes"
)

func cacheLabJSON(t *testing.T, name string, value any) {
	t.Helper()
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(os.Getenv("CACHE_LAB_OUT"), name), append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

var cacheLabStart = time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
var cacheLabNodes = []p.Candidate{
	{ID: "w1", Ready: true, Mode: p.Active, FreeCapacity: 1},
	{ID: "w2", Ready: true, Mode: p.Active, FreeCapacity: 1},
	{ID: "w3", Ready: true, Mode: p.Active, FreeCapacity: 1},
	{ID: "w4", Ready: true, Mode: p.Active, FreeCapacity: 1},
}

func cacheLabHash(t *testing.T, id string) string {
	t.Helper()
	d, err := p.Select(p.HRW, id, cacheLabNodes, cacheLabStart)
	if err != nil {
		t.Fatal(err)
	}
	return d.WorkerID
}

type cacheLabCounts struct {
	Trace                             string
	Resolver                          string
	Steps, SourceCalls, HRWSelections int
	Cache                             *CacheStats
}

func TestCacheLabTraces(t *testing.T) {
	f, err := os.Create(filepath.Join(os.Getenv("CACHE_LAB_OUT"), "traces.csv.gz"))
	if err != nil {
		t.Fatal(err)
	}
	z := gzip.NewWriter(f)
	w := csv.NewWriter(z)
	t.Cleanup(func() {
		w.Flush()
		for _, err := range []error{w.Error(), z.Close(), f.Close()} {
			if err != nil {
				t.Error(err)
			}
		}
	})
	if err := w.Write([]string{"trace", "variant", "logical_ms", "object", "worker", "source_calls", "hrw_select", "hit", "miss"}); err != nil {
		t.Fatal(err)
	}

	ids := make([]string, 4096)
	owners := make(map[string]route, len(ids))
	for i := range ids {
		ids[i] = fmt.Sprintf("o-%04d", i)
		owners[ids[i]] = route{ids[i], cacheLabHash(t, ids[i]), 1}
	}
	var sums []cacheLabCounts
	for _, trace := range []string{"repeat", "cycle", "skew"} {
		rng := rand.New(rand.NewPCG(20261202, 26))
		path := make([]string, 12000)
		for i := range path {
			index := 0
			switch trace {
			case "cycle":
				index = i % len(ids)
			case "skew":
				if i%5 != 4 {
					index = rng.IntN(32)
				} else {
					index = 32 + rng.IntN(len(ids)-32)
				}
			}
			path[i] = ids[index]
		}

		for _, variant := range []string{"directory", "hrw", "lru_30s", "lru_250ms"} {
			now := cacheLabStart
			sum := cacheLabCounts{Trace: trace, Resolver: variant, Steps: len(path)}
			lookup := func(_ context.Context, id string) (route, error) {
				sum.SourceCalls++
				return owners[id], nil
			}
			ttl := 30 * time.Second
			if variant == "lru_250ms" {
				ttl = 250 * time.Millisecond
			}
			h := New(Config{CacheEntries: 128, CacheBytes: 64 << 20, CacheTTL: ttl}, nil, nil)
			h.routes.now = func() time.Time { return now }
			h.routes.find = lookup
			for i, id := range path {
				now = cacheLabStart.Add(time.Duration(i) * time.Millisecond)
				before := h.Stats()
				oldCall, oldHash := sum.SourceCalls, sum.HRWSelections
				var worker string
				switch variant {
				case "directory":
					r, err := lookup(context.Background(), id)
					if err != nil || r != owners[id] {
						t.Fatal(id, r, err)
					}
					worker = r.workerID
				case "hrw":
					sum.HRWSelections++
					worker = cacheLabHash(t, id)
				default:
					r, err := h.routes.resolve(context.Background(), id)
					if err != nil || r != owners[id] {
						t.Fatal(id, r, err)
					}
					worker = r.workerID
				}
				if worker != owners[id].workerID {
					t.Fatalf("%s %d wrong worker", variant, i)
				}
				after := h.Stats()
				row := []string{trace, variant, strconv.Itoa(i), id, worker,
					strconv.Itoa(sum.SourceCalls - oldCall), strconv.Itoa(sum.HRWSelections - oldHash),
					strconv.FormatUint(after.Hits-before.Hits, 10), strconv.FormatUint(after.Misses-before.Misses, 10)}
				if err := w.Write(row); err != nil {
					t.Fatal(err)
				}
			}
			if variant == "lru_30s" || variant == "lru_250ms" {
				s := h.Stats()
				sum.Cache = &s
				if s.Hits+s.Misses != uint64(sum.Steps) || s.Misses != uint64(sum.SourceCalls) ||
					s.Entries > 128 || s.Stale != 0 {
					t.Fatal(sum, s)
				}
			}
			sums = append(sums, sum)
		}
	}
	cacheLabJSON(t, "traces.json", sums)
}

func TestCacheLabCoalescing(t *testing.T) {
	var stats CacheStats
	var calls atomic.Int32
	synctest.Test(t, func(t *testing.T) {
		h := New(Config{MaxLookups: 1}, nil, nil)
		release := make(chan struct{})
		h.routes.find = func(ctx context.Context, id string) (route, error) {
			calls.Add(1)
			select {
			case <-release:
				return route{id, "w1", 1}, nil
			case <-ctx.Done():
				return route{}, ctx.Err()
			}
		}
		done := make(chan error, 64)
		for range 64 {
			go func() {
				r, err := h.routes.resolve(context.Background(), "cold")
				if err == nil && r != (route{"cold", "w1", 1}) {
					err = fmt.Errorf("wrong route %v", r)
				}
				done <- err
			}()
		}
		synctest.Wait()
		close(release)
		for range 64 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		stats = h.Stats()
		if calls.Load() != 1 || stats.Hits != 0 || stats.Misses != 64 {
			t.Fatal(calls.Load(), stats)
		}
	})
	cacheLabJSON(t, "coalescing.json", map[string]any{"waiters": 64, "source_calls": calls.Load(), "cache": stats})
}

func TestCacheLabInFlightTransfer(t *testing.T) {
	id := "a/b"
	old := route{id, cacheLabHash(t, id), 1}
	next := route{id, "w1", 2}
	if next.workerID == old.workerID {
		next.workerID = "w2"
	}
	current := old
	var reads atomic.Int32
	store := storageStub{get: func(_ context.Context, key string) (*pb.GetOwnerResponse, error) {
		reads.Add(1)
		if key != id {
			return nil, fmt.Errorf("unexpected id %q", key)
		}
		resp := active(key, current.epoch)
		resp.GetActive().Owner.WorkerId = current.workerID
		return resp, nil
	}}
	started, moved := make(chan struct{}), make(chan struct{})
	go func() {
		<-started
		current = next
		close(moved)
	}()
	var attempts []string
	var effects int
	w := workerStub{invoke: func(_ context.Context, q *pb.InvokeObjectRequest) (*pb.InvokeObjectResponse, error) {
		r, err := ownerRoute(q.Owner, id)
		if err != nil {
			return nil, err
		}
		if len(attempts) == 0 {
			close(started)
			<-moved
		}
		attempts = append(attempts, fmt.Sprintf("%s/%d %s", r.workerID, r.epoch, q.Operation.RequestId))
		if r != current {
			return nil, rpcError(codes.FailedPrecondition, pb.ErrorCode_ERROR_CODE_STALE_OWNER)
		}
		effects++
		return &pb.InvokeObjectResponse{Owner: q.Owner, Outcome: outcome("1")}, nil
	}}
	h := New(Config{Token: "secret"}, store, backendStub{worker: w})
	if r, err := h.routes.resolve(context.Background(), id); err != nil || r != old {
		t.Fatal(r, err)
	}
	post(t, h, "invoke", invokeBody, 200)
	after, err := h.routes.resolve(context.Background(), id)
	if err != nil || after != next {
		t.Fatal(after, err)
	}
	stats := h.Stats()
	if len(attempts) != 2 || attempts[0] != fmt.Sprintf("%s/1 k", old.workerID) || attempts[1] != fmt.Sprintf("%s/2 k", next.workerID) || effects != 1 || stats.Stale != 1 || stats.Misses != 2 || stats.Hits != 2 || reads.Load() != 2 {
		t.Fatal(attempts, effects, stats, reads.Load())
	}
	direct, err := h.findOwner(context.Background(), id)
	hashTarget := cacheLabHash(t, id)
	if err != nil || direct != next || hashTarget != old.workerID {
		t.Fatal(direct, hashTarget, err)
	}
	cacheLabJSON(t, "transfer.json", map[string]any{
		"old_owner": old.owner(), "new_owner": next.owner(), "gateway_attempts": attempts,
		"gateway_lookup_calls": reads.Load() - 1, "gateway_stats": stats, "stub_effects": effects,
		"direct_after_transfer": direct.owner(), "hrw_after_transfer": hashTarget,
	})
}
