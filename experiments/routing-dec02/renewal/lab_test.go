package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/routing/internal/placement"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Each worker is scanned serially by renewLoop. Separate workers have separate rows and counters.
type leaseLabCounts struct {
	Assigned, Listed, Confirmed, Submitted, Renewed, Expired int
	ListRPC, ConfirmRPC, RenewRPC                            int
	ScanStartedMS                                            int64 `json:",omitempty"`
	LastWriteMS                                              int64
}
type leaseLabWorker struct {
	leaseLabCounts
	rows    []*pb.PlacementEntry
	byID    map[string]int
	written map[string]bool
}

type leaseLabStore struct {
	pb.PlacementServiceClient
	workers      map[string]*leaseLabWorker
	start        time.Time
	rtt          time.Duration
	confirmEvery int
}

func (s *leaseLabStore) ListPlacements(ctx context.Context, req *pb.ListPlacementsRequest, _ ...grpc.CallOption) (*pb.ListPlacementsResponse, error) {
	started := time.Since(s.start).Milliseconds()
	time.Sleep(s.rtt)
	w := s.workers[req.GetWorkerId()]
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w == nil || req.PageSize != 128 {
		return nil, fmt.Errorf("bad page request")
	}
	offset := 0
	if len(req.PageToken) > 0 {
		var err error
		offset, err = strconv.Atoi(string(req.PageToken))
		if err != nil {
			return nil, err
		}
	}
	end := min(offset+int(req.PageSize), len(w.rows))
	resp := &pb.ListPlacementsResponse{Placements: w.rows[offset:end]}
	if end < len(w.rows) {
		resp.NextPageToken = []byte(strconv.Itoa(end))
	}
	if w.ListRPC == 0 {
		w.ScanStartedMS = started
	}
	w.ListRPC++
	w.Listed += end - offset
	return resp, nil
}

func (s *leaseLabStore) confirm(id string, req *pb.ConfirmAssignmentsRequest) (*pb.ConfirmAssignmentsResponse, error) {
	time.Sleep(s.rtt)
	w := s.workers[id]
	if req.WorkerId != id || len(req.Assignments) == 0 || len(req.Assignments) > 128 {
		return nil, fmt.Errorf("bad confirm")
	}
	w.ConfirmRPC++
	result := &pb.ConfirmAssignmentsResponse{WorkerId: id}
	for _, o := range req.Assignments {
		i, ok := w.byID[o.ObjectId]
		if !ok || !proto.Equal(w.rows[i].GetAssigned().Owner, o) {
			return nil, fmt.Errorf("bad owner")
		}
		if i%s.confirmEvery == 0 {
			result.Confirmed = append(result.Confirmed, proto.CloneOf(o))
		}
	}
	w.Confirmed += len(result.Confirmed)
	return result, nil
}

func (s *leaseLabStore) RenewLeases(ctx context.Context, req *pb.RenewLeasesRequest, _ ...grpc.CallOption) (*pb.RenewLeasesResponse, error) {
	time.Sleep(s.rtt)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.ControllerTerm != 12 || len(req.Renewals) == 0 || len(req.Renewals) > 128 {
		return nil, fmt.Errorf("bad renew request")
	}
	now := time.Now()
	w := s.workers[req.Renewals[0].Owner.WorkerId]
	w.RenewRPC++
	w.LastWriteMS = now.Sub(s.start).Milliseconds()
	resp := new(pb.RenewLeasesResponse)
	for _, r := range req.Renewals {
		i, ok := w.byID[r.Owner.ObjectId]
		if !ok || i%s.confirmEvery != 0 || w.written[r.Owner.ObjectId] {
			return nil, fmt.Errorf("unexpected renewal %s", r.Owner.ObjectId)
		}
		lease := w.rows[i].GetAssigned()
		if !proto.Equal(r.Owner, lease.Owner) || !proto.Equal(r.ExpectedLeaseUntil, lease.LeaseUntil) {
			return nil, fmt.Errorf("owner or deadline mismatch")
		}
		w.written[r.Owner.ObjectId] = true
		w.Submitted++
		result := &pb.LeaseRenewalResult{RequestedOwner: r.Owner}
		if now.Before(lease.LeaseUntil.AsTime()) {
			lease.LeaseUntil = timestamppb.New(now.Add(9 * time.Second))
			w.Renewed++
			result.Outcome = &pb.LeaseRenewalResult_Current{Current: lease}
		} else {
			w.Expired++
			result.Outcome = &pb.LeaseRenewalResult_Rejected{Rejected: &emptypb.Empty{}}
		}
		resp.Results = append(resp.Results, result)
	}
	return resp, nil
}

// Workers is called once per pass. The second call records the next start, then stops the loop.
type leaseLabDirectory struct {
	directory
	ids    []string
	cancel context.CancelFunc
	passes int
	next   time.Time
}

func (d *leaseLabDirectory) Workers(context.Context) ([]string, error) {
	d.passes++
	if d.passes == 2 {
		d.next = time.Now()
		d.cancel()
		return nil, context.Canceled
	}
	return d.ids, nil
}

type leaseLabResult struct {
	Assigned, Workers, RTTms, ConfirmEvery int
	PassMS, NextStartMS                    int64
	HotHalf                                bool `json:",omitempty"`
	Nodes                                  map[string]leaseLabCounts
}

type leaseLabConfig struct {
	assigned, workers, rtt, every int
	hotHalf                       bool
}

func (c leaseLabConfig) nodeSize(j int) int {
	total, n := c.assigned, c.workers
	if c.hotHalf {
		if j == 0 {
			return total / 2
		}
		total -= total / 2
		n--
		j--
	}
	size := total / n
	if j < total%n {
		size++
	}
	return size
}

func TestLeaseLab(t *testing.T) {
	var configs []leaseLabConfig
	for _, workers := range []int{1, 2, 4} {
		for _, rtt := range []int{1, 2, 4} {
			configs = append(configs, leaseLabConfig{100000, workers, rtt, 1, false})
		}
	}
	configs = append(configs, leaseLabConfig{10000, 4, 4, 1, false}, leaseLabConfig{100000, 4, 4, 10, false})
	runLeaseLab(t, configs, "passes.json")
}

func TestLeaseMatrix(t *testing.T) {
	var configs []leaseLabConfig
	for _, total := range []int{10000, 100000} {
		for _, n := range []int{1, 2, 3, 4, 5, 10, 15, 25, 50, 100} {
			for _, rtt := range []int{1, 4, 10} {
				configs = append(configs, leaseLabConfig{total, n, rtt, 1, false})
			}
			if n >= 2 {
				configs = append(configs, leaseLabConfig{total, n, 4, 1, true})
			}
		}
	}
	runLeaseLab(t, configs, "matrix-nodes.json")
}

func runLeaseLab(t *testing.T, configs []leaseLabConfig, filename string) {
	t.Helper()
	var results []leaseLabResult
	for _, c := range configs {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dir := &leaseLabDirectory{directory: directory{}, cancel: cancel}
			store := &leaseLabStore{workers: map[string]*leaseLabWorker{}, start: time.Now(), rtt: time.Duration(c.rtt) * time.Millisecond, confirmEvery: c.every}
			deadline := timestamppb.New(store.start.Add(9 * time.Second))
			result := leaseLabResult{Assigned: c.assigned, Workers: c.workers, RTTms: c.rtt, ConfirmEvery: c.every, HotHalf: c.hotHalf, Nodes: map[string]leaseLabCounts{}}
			for j := 0; j < c.workers; j++ {
				id := fmt.Sprintf("w%d", j+1)
				dir.ids = append(dir.ids, id)
				dir.directory[id] = worker{confirm: func(req *pb.ConfirmAssignmentsRequest) (*pb.ConfirmAssignmentsResponse, error) {
					return store.confirm(id, req)
				}}
				w := &leaseLabWorker{byID: map[string]int{}, written: map[string]bool{}}
				store.workers[id] = w
				for i := 0; i < c.nodeSize(j); i++ {
					obj := fmt.Sprintf("%s/o%05d", id, i)
					o := &pb.Owner{ObjectId: obj, WorkerId: id, Epoch: 1}
					w.byID[obj] = i
					lease := &pb.OwnerLease{Owner: o, LeaseUntil: deadline}
					w.rows = append(w.rows, &pb.PlacementEntry{Assignment: &pb.PlacementEntry_Assigned{Assigned: lease}})
				}
				w.Assigned = len(w.rows)
			}
			controller := New(store, dir, placement.HRW)
			controller.renewLoop(&session{ctx: ctx, cancel: cancel, term: 12})
			result.NextStartMS = dir.next.Sub(store.start).Milliseconds()
			// The controller consumes worker IDs in order, sending each to the first free lane.
			lanes := make([]int64, min(c.workers, 4))
			counted := 0
			for _, id := range dir.ids {
				w := store.workers[id]
				counted += w.Assigned
				lane := 0
				for k, v := range lanes {
					if v < lanes[lane] {
						lane = k
					}
				}
				start := lanes[lane]
				pages := (w.Assigned + 127) / 128
				wantConfirm := (w.Assigned + c.every - 1) / c.every
				wantPass := start + int64(3*pages*c.rtt)
				lanes[lane] = wantPass
				if w.ListRPC != pages || w.ConfirmRPC != pages || w.RenewRPC != pages || w.Listed != w.Assigned || w.Submitted != wantConfirm || w.Confirmed != wantConfirm || w.Renewed+w.Expired != wantConfirm || w.ScanStartedMS != start || w.LastWriteMS != wantPass {
					t.Fatalf("unexpected %s %+v", id, w.leaseLabCounts)
				}
				var wantExpired int
				for i := 0; i < w.Assigned; i += c.every {
					if start+int64(3*(i/128+1)*c.rtt) >= 9000 {
						wantExpired++
					}
				}
				if w.Expired != wantExpired {
					t.Fatalf("got %d expired, want %d", w.Expired, wantExpired)
				}
				result.Nodes[id] = w.leaseLabCounts
				result.PassMS = max(result.PassMS, w.LastWriteMS)
			}
			if counted != c.assigned {
				t.Fatal(counted, c.assigned)
			}
			if dir.passes != 2 || result.NextStartMS != max(3000, result.PassMS) {
				t.Fatalf("next start %d, pass %d", result.NextStartMS, result.PassMS)
			}
			results = append(results, result)
		})
	}
	data, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(os.Getenv("RENEWAL_LAB_OUT"), filename), append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}
