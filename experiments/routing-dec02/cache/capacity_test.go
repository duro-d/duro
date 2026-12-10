package gateway

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestCapacityOnSkewTrace(t *testing.T) {
	input, err := os.Open(os.Getenv("DURO_TRACE"))
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	reader := csv.NewReader(input)
	reader.Comma = '\t'
	reader.FieldsPerRecord = 3
	rows, err := reader.ReadAll()
	if err != nil || len(rows) != 12000 {
		t.Fatalf("read %d trace rows: %v", len(rows), err)
	}

	var trace []route
	catalog := make(map[string]route)
	for step, row := range rows {
		if row[0] != strconv.Itoa(step) {
			t.Fatalf("expected millisecond %d, got %s", step, row[0])
		}
		entry := route{objectID: row[1], workerID: row[2], epoch: 1}
		trace = append(trace, entry)
		catalog[entry.objectID] = entry
	}

	var output bytes.Buffer
	fmt.Fprintln(&output, "capacity,requests,cache_hits,directory_reads,hot_reads,other_reads,route_errors")
	wantReads := map[int]int{32: 5288, 128: 2368}
	for _, capacity := range []int{16, 32, 64, 128, 256} {
		handler := New(Config{CacheEntries: capacity, CacheBytes: 64 << 20, CacheTTL: 30 * time.Second}, nil, nil)
		now := time.Unix(0, 0)
		handler.routes.now = func() time.Time { return now }
		var reads, hotReads, routeErrors int
		handler.routes.find = func(_ context.Context, id string) (route, error) {
			reads++
			// The trace uses fixed-width IDs. Its hot set is o-0000 through o-0031.
			if id < "o-0032" {
				hotReads++
			}
			return catalog[id], nil
		}
		for _, want := range trace {
			got, err := handler.routes.resolve(context.Background(), want.objectID)
			if err != nil || got != want {
				routeErrors++
			}
			now = now.Add(time.Millisecond)
		}
		stats := handler.Stats()
		if routeErrors != 0 || stats.Entries != capacity || int(stats.Misses) != reads || int(stats.Hits)+reads != len(trace) {
			t.Fatalf("capacity %d: %+v, %d reads, %d route errors", capacity, stats, reads, routeErrors)
		}
		if expected, ok := wantReads[capacity]; ok && reads != expected {
			t.Fatalf("capacity %d: got %d directory reads, want %d", capacity, reads, expected)
		}
		fmt.Fprintf(&output, "%d,%d,%d,%d,%d,%d,%d\n", capacity, len(trace), stats.Hits, reads, hotReads, reads-hotReads, routeErrors)
	}
	if err := os.WriteFile(os.Getenv("DURO_RESULT"), output.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
}
