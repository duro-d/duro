package database

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestPatroniShortProfile(t *testing.T) {
	l := newLoadTrial(t)
	for _, concurrency := range []int{1, 4, 8, 12, 16} {
		l.prefix = fmt.Sprintf("%s-w%d", l.prefix, concurrency)
		items := l.seed(concurrency, 100000)
		measureProfile(t, l, "commit", concurrency, func(ctx context.Context, worker int) error {
			item := &items[worker]
			reply, err := CommitExecution(ctx, nil, l.debit(*item))
			if err != nil {
				return err
			}
			if reply.AppliedRevision != item.revision+1 {
				return fmt.Errorf("revision %d after %d", reply.AppliedRevision, item.revision)
			}
			item.revision = reply.AppliedRevision
			item.balance--
			return nil
		})
	}

	l.prefix += "-read"
	items := l.seed(4, 100000)
	for _, confirmed := range []bool{false, true} {
		kind := "read_local"
		if confirmed {
			kind = "read_confirmed"
		}
		measureProfile(t, l, kind, len(items), func(ctx context.Context, worker int) error {
			pool := ctx.Value(primaryKey{}).(*primarySession).pool
			if confirmed {
				pool = nil
			} else {
				// Baseline on the same primary, without the confirmation wrapper.
				ctx = context.WithValue(ctx, primaryKey{}, (*primarySession)(nil))
			}
			id := items[worker].lease.GetOwner().GetObjectId()
			reply, err := ReadObject(ctx, pool, id)
			if err != nil {
				return err
			}
			if string(reply.GetKv()["balance"].GetUtf8()) != "100000" {
				return fmt.Errorf("wrong balance on %s", id)
			}
			return nil
		})
	}

	l.prefix += "-renew"
	items = l.seed(32, 100000)
	measureProfile(t, l, "renew_32", 1, func(ctx context.Context, _ int) error {
		return l.renew(ctx, items)
	})
}

func measureProfile(t *testing.T, l loadTrial, ops string, concurrency int, work func(context.Context, int) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	bind := l.f.manager.Bind
	if ops == "renew_32" {
		bind = l.f.manager.BindReserved
	}
	bound, err := bind(ctx)
	if err != nil {
		t.Fatal(err)
	}
	samples := make([][]time.Duration, concurrency)
	failures := make([]int, concurrency)
	var group syncWait
	start := time.Now()
	until := start.Add(2 * time.Second)
	for worker := range concurrency {
		group.goWork(func() error {
			for time.Now().Before(until) {
				attempt := time.Now()
				if err := work(bound, worker); err != nil {
					failures[worker]++
					return err
				}
				samples[worker] = append(samples[worker], time.Since(attempt))
			}
			return nil
		})
	}
	group.wg.Wait()
	elapsed := time.Since(start)
	var durations []time.Duration
	totalErrors := 0
	for i, rows := range samples {
		durations = append(durations, rows...)
		totalErrors += failures[i]
	}
	if len(durations) == 0 || group.err != nil {
		t.Fatalf("%s/%d: completed %d, stopped workers %d: %v", ops, concurrency, len(durations), totalErrors, group.err)
	}
	slices.Sort(durations)
	percentile := func(p int) float64 {
		return float64(durations[(p*len(durations)+99)/100-1]) / float64(time.Millisecond)
	}
	t.Logf("PROFILE %s", resultJSON(map[string]any{
		"operation": ops, "concurrency": concurrency, "attempted": len(durations) + totalErrors,
		"completed": len(durations), "elapsed_ms": elapsed.Milliseconds(), "operations_per_s": float64(len(durations)) / elapsed.Seconds(),
		"p50_ms": percentile(50), "p95_ms": percentile(95), "p99_ms": percentile(99),
	}))
}
