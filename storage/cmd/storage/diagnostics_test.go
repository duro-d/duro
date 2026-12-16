package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestReadinessOnDatabaseLoss(t *testing.T) {
	project := os.Getenv("DURO_STORAGE_TEST_READINESS_PROJECT")
	if !strings.HasPrefix(project, "duro-storage-") {
		t.Skip("set DURO_STORAGE_TEST_READINESS_PROJECT to a dedicated Compose lab")
	}
	address := os.Getenv("DURO_STORAGE_TEST_ADDRESS")
	httpAddress := os.Getenv("DURO_STORAGE_TEST_HTTP_ADDRESS")
	if address == "" || httpAddress == "" {
		t.Fatal("set both Storage test addresses for the readiness check")
	}
	compose := func(action string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, "docker", "compose", "-p", project, "-f", "../../compose.yaml", action, "postgres").CombinedOutput()
		if err != nil {
			t.Fatalf("compose %s postgres: %v\n%s", action, err, out)
		}
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	health := healthpb.NewHealthClient(conn)
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	get := func(path string) (int, string, error) {
		resp, err := client.Get("http://" + httpAddress + path)
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body), err
	}
	wait := func(httpStatus int, grpcStatus healthpb.HealthCheckResponse_ServingStatus) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		var last string
		for time.Now().Before(deadline) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			reply, grpcErr := health.Check(ctx, &healthpb.HealthCheckRequest{Service: pb.ExecutionStateService_ServiceDesc.ServiceName})
			cancel()
			ready, _, readyErr := get("/readyz")
			live, _, liveErr := get("/healthz")
			if grpcErr == nil && reply.GetStatus() == grpcStatus && readyErr == nil && ready == httpStatus &&
				liveErr == nil && live == http.StatusOK {
				t.Logf("HTTP ready %d, HTTP live %d, gRPC %s", ready, live, reply.GetStatus())
				return
			}
			last = fmt.Sprintf("ready %d (%v), live %d (%v), gRPC %s (%v)", ready, readyErr, live, liveErr, reply.GetStatus(), grpcErr)
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("readiness did not converge: %s", last)
	}

	wait(http.StatusOK, healthpb.HealthCheckResponse_SERVING)
	t.Cleanup(func() { compose("start") })
	compose("stop")
	wait(http.StatusServiceUnavailable, healthpb.HealthCheckResponse_NOT_SERVING)
	compose("start")
	wait(http.StatusOK, healthpb.HealthCheckResponse_SERVING)

	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		code, scrape, err := get("/metrics")
		if err == nil && code == http.StatusOK && strings.Contains(scrape, "duro_storage_database_stats_available 1") &&
			strings.Contains(scrape, "duro_storage_expired_leases ") && strings.Contains(scrape, "duro_storage_postgres_wal_bytes ") &&
			strings.Contains(scrape, "duro_storage_receipt_table_bytes ") {
			return
		}
	}
	t.Fatal("database statistics were not exposed after recovery")
}
