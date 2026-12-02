package placement_test

import (
	"compress/gzip"
	"encoding/csv"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	p "github.com/duro-d/duro/routing/internal/placement"
)

var instant = time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)

func csvOutput(t *testing.T, name string) *csv.Writer {
	t.Helper()
	f, err := os.Create(filepath.Join(os.Getenv("PLACEMENT_OUTPUT"), name))
	if err != nil {
		t.Fatal(err)
	}
	g := gzip.NewWriter(f)
	w := csv.NewWriter(g)
	t.Cleanup(func() {
		w.Flush()
		for _, err := range []error{w.Error(), g.Close(), f.Close()} {
			if err != nil {
				t.Error(err)
			}
		}
	})
	return w
}

func equalNodes() []p.Candidate {
	nodes := make([]p.Candidate, 4)
	for i := range nodes {
		nodes[i] = p.Candidate{
			ID: fmt.Sprintf("w%d", i+1), Ready: true, Mode: p.Active, FreeCapacity: 1,
			Sample: p.Sample{At: instant, QueueLimit: 16, BusyFraction: .25},
		}
	}
	return nodes
}

type snapshot struct {
	name   string
	policy p.Policy
	nodes  []p.Candidate
}

func TestLabInventory(t *testing.T) {
	equal := equalNodes()
	var cases []snapshot
	for _, n := range []int{1, 2, 3, 4} {
		for _, policy := range []p.Policy{p.HRW, p.Load} {
			cases = append(cases, snapshot{fmt.Sprintf("%s%d", policy, n), policy, equal[:n]})
		}
	}
	grads := slices.Clone(equal)
	for i := range grads {
		grads[i].Sample.Queue = i + 1
	}
	stale := slices.Clone(grads)
	for i := range stale {
		stale[i].Sample.At = instant.Add(-3*time.Second - time.Nanosecond)
	}
	only := slices.Clone(stale)
	only[3].Sample.At = instant.Add(-3 * time.Second)
	cases = append(cases,
		snapshot{"hrw_grad", p.HRW, grads}, snapshot{"load_grad", p.Load, grads},
		snapshot{"hrw_only_w4", p.HRW, only}, snapshot{"load_only_w4", p.Load, only},
		snapshot{"hrw_stale", p.HRW, stale}, snapshot{"load_stale", p.Load, stale},
	)

	w := csvOutput(t, "inventory.csv.gz")
	header := []string{"object"}
	for _, c := range cases {
		header = append(header, c.name)
	}
	header = append(header, "join_w4")
	if err := w.Write(header); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(20261202, 19))
	for range 100_000 {
		object := fmt.Sprintf("o-%016x", rng.Uint64())
		row := []string{object}
		var oldOwner string
		for _, c := range cases {
			d, err := p.Select(c.policy, object, c.nodes, instant)
			if err != nil {
				t.Fatal(err)
			}
			if c.name == "hrw3" {
				oldOwner = d.WorkerID
			}
			cell := d.WorkerID
			if d.Fallback {
				cell += "*"
			}
			row = append(row, cell)
		}
		a := p.Assignment{ObjectID: object, WorkerID: oldOwner, Epoch: 1}
		m, ok := p.PlanJoin("w4", equal, []p.Assignment{a}, p.Limits{}, instant)
		target := ""
		if ok {
			if m.Source != a {
				t.Fatalf("unexpected source for join: %+v", m)
			}
			target = m.Target
		}
		row = append(row, target)
		if err := w.Write(row); err != nil {
			t.Fatal(err)
		}
	}
}

func window(node p.Candidate, busy float64) p.LoadWindow {
	node.Sample.BusyFraction = busy
	a, b := node.Sample, node.Sample
	a.At = instant.Add(-2 * time.Second)
	b.At = instant.Add(-time.Second)
	return p.LoadWindow{Worker: node, Previous: [2]p.Sample{a, b}}
}

func TestLabMoves(t *testing.T) {
	w := csvOutput(t, "plans.csv.gz")
	if err := w.Write([]string{"case", "base_gap", "object_busy", "move", "target"}); err != nil {
		t.Fatal(err)
	}
	nodes := equalNodes()
	source := window(nodes[0], 1)
	for _, gap := range []float64{.125, .25, .375, .5} {
		target := window(nodes[1], 1-2*gap)
		for i := 1; i <= 8; i++ {
			share := float64(i) / 8
			obj := p.HotObject{
				Assignment: p.Assignment{ObjectID: "hot", Epoch: 1, WorkerID: nodes[0].ID},
				CallCount:  1, BusyFraction: share,
			}
			for _, label := range []string{"steady", "two_windows", "stale_oldest", "cooldown_59s", "cooldown_60s", "in_flight"} {
				dst, hot := target, obj
				var limits p.Limits
				switch label {
				case "two_windows":
					dst.Previous[0].BusyFraction = source.Previous[0].BusyFraction
				case "stale_oldest":
					dst.Previous[0].At = instant.Add(-3*time.Second - time.Nanosecond)
				case "cooldown_59s":
					hot.LastMoved = instant.Add(-59 * time.Second)
				case "cooldown_60s":
					hot.LastMoved = instant.Add(-60 * time.Second)
				case "in_flight":
					limits.InFlight = true
				}
				m, ok := p.PlanLoad(source, []p.LoadWindow{dst}, []p.HotObject{hot}, limits, instant)
				if ok && m.Source != hot.Assignment {
					t.Fatalf("unexpected source for load: %+v", m)
				}
				if err := w.Write([]string{label, fmt.Sprint(gap), fmt.Sprint(share), strconv.FormatBool(ok), m.Target}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}
