// Read each worker's published window so the controller's aggregate busy gauges can be attributed.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type sample struct {
	Ready       bool    `json:"ready"`
	WindowMs    uint32  `json:"window_ms"`
	AgeMs       uint64  `json:"age_ms"`
	Queue       uint32  `json:"queue"`
	Busy        float64 `json:"busy"`
	AnchorCalls uint64  `json:"anchor_calls"`
}

func collect(file, anchor string) (map[string]sample, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var registry map[string]string
	if err := json.Unmarshal(data, &registry); err != nil {
		return nil, err
	}
	out := make(map[string]sample, len(registry))
	for worker, addr := range registry {
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		result, err := pb.NewWorkerServiceClient(conn).PollWorker(ctx, &pb.PollWorkerRequest{WorkerId: worker})
		cancel()
		conn.Close()
		if err != nil {
			return nil, err
		}
		if result.WorkerId != worker || result.Load == nil {
			return nil, fmt.Errorf("no window for %s", worker)
		}
		load := result.Load
		s := sample{Ready: result.Ready, WindowMs: load.WindowMs, AgeMs: load.AgeMs, Queue: load.QueueDepth, Busy: load.BusyFraction}
		for _, h := range load.HotObjects {
			if h.GetOwner().GetObjectId() == anchor {
				s.AnchorCalls = h.CallCount
			}
		}
		out[worker] = s
	}
	return out, nil
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: hot-poll membership.json anchor")
		os.Exit(2)
	}
	out, err := collect(os.Args[1], os.Args[2])
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(out)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
