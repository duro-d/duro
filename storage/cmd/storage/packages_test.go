package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func newPackage(kind, version, bundle string, methods ...string) *pb.CodePackage {
	digest := sha256.Sum256([]byte(bundle))
	return &pb.CodePackage{
		Bundle: []byte(bundle),
		Manifest: &pb.CodeManifest{
			Code:    &pb.CodeRef{Type: kind, Version: version, Sha256: digest[:]},
			Runtime: "javascript-v8",
			Format:  "esm",
			Methods: methods,
		},
	}
}

func requireRPCError(t *testing.T, err error, code codes.Code, want pb.ErrorCode) {
	t.Helper()
	s := status.Convert(err)
	if s.Code() != code {
		t.Fatalf("status = %v, want %s", err, code)
	}
	for _, detail := range s.Details() {
		if detail, ok := detail.(*pb.ErrorDetail); ok && detail.Code == want {
			return
		}
	}
	t.Fatalf("details = %v, want %s", s.Details(), want)
}

func TestPackageValidation(t *testing.T) {
	invalidCases := map[string]func(*pb.CodePackage){
		"missing manifest":  func(p *pb.CodePackage) { p.Manifest = nil },
		"missing reference": func(p *pb.CodePackage) { p.Manifest.Code = nil },
		"empty type":        func(p *pb.CodePackage) { p.Manifest.Code.Type = "" },
		"empty version":     func(p *pb.CodePackage) { p.Manifest.Code.Version = "" },
		"empty bundle":      func(p *pb.CodePackage) { p.Bundle = nil },
		"invalid UTF-8 bundle": func(p *pb.CodePackage) {
			p.Bundle = []byte{0xff}
			digest := sha256.Sum256(p.Bundle)
			p.Manifest.Code.Sha256 = digest[:]
		},
		"wrong digest":      func(p *pb.CodePackage) { p.Manifest.Code.Sha256[0] ^= 1 },
		"short digest":      func(p *pb.CodePackage) { p.Manifest.Code.Sha256 = []byte{0} },
		"invalid runtime":   func(p *pb.CodePackage) { p.Manifest.Runtime = "node" },
		"invalid format":    func(p *pb.CodePackage) { p.Manifest.Format = "commonjs" },
		"duplicate methods": func(p *pb.CodePackage) { p.Manifest.Methods = []string{"read", "read"} },
		"empty method":      func(p *pb.CodePackage) { p.Manifest.Methods = []string{""} },
	}
	for name, update := range invalidCases {
		t.Run(name, func(t *testing.T) {
			p := newPackage("Counter", "v1", "export {}")
			update(p)
			_, err := validatePackage(p)
			requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
		})
	}

	const edgeType = "<&>"
	const edgeVersion = "рэліз"
	methods := []string{"quote\"\\\u0000\n", "\u2028😀"}
	// Compact UTF-8 size measured on the same JSON fields as the Rust adapter.
	const compact = `{"type":"<&>","version":"рэліз","runtime":"javascript-v8","format":"esm","sha256":"0000000000000000000000000000000000000000000000000000000000000000","methods":["quote\"\\\u0000\n"," 😀"]}`
	limit := maxPackageBytes - len(compact)
	boundary := newPackage(edgeType, edgeVersion, strings.Repeat("x", limit), methods...)
	if _, err := validatePackage(boundary); err != nil {
		t.Fatalf("exactly one MiB: %v", err)
	}
	over := newPackage(edgeType, edgeVersion, strings.Repeat("x", limit+1), methods...)
	_, err := validatePackage(over)
	requireRPCError(t, err, codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED)
}

// Run against a migrated local instance with DURO_STORAGE_TEST_ADDRESS set.
func TestPackageRPC(t *testing.T) {
	address := os.Getenv("DURO_STORAGE_TEST_ADDRESS")
	if address == "" {
		t.Skip("set DURO_STORAGE_TEST_ADDRESS to run the PostgreSQL integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	placement := pb.NewPlacementServiceClient(conn)
	execution := pb.NewExecutionStateServiceClient(conn)
	kind := fmt.Sprintf("%s:%d", strings.Repeat("д", 1600), time.Now().UnixNano())
	v1 := newPackage(kind, "v1", "export const x = 1;\r\n", "a", "b")
	other := newPackage(kind, "v1", "export const x = 2;", "a", "b")
	register := func(pkg *pb.CodePackage) (*pb.CodeRef, error) {
		reply, err := placement.RegisterType(ctx, &pb.RegisterTypeRequest{Code: pkg}, grpc.WaitForReady(true))
		return reply.GetCode(), err
	}
	type registration struct {
		pkg  *pb.CodePackage
		code *pb.CodeRef
		err  error
	}

	start := make(chan struct{})
	results := make(chan registration, 8)
	for i := 0; i < cap(results); i++ {
		pkg := v1
		if i%2 == 0 {
			pkg = other
		}
		go func() {
			<-start
			code, err := register(pkg)
			results <- registration{pkg, code, err}
		}()
	}
	close(start)
	var all []registration
	var winner *pb.CodePackage
	for i := 0; i < cap(results); i++ {
		result := <-results
		all = append(all, result)
		if result.err == nil {
			winner = result.pkg
		}
	}
	if winner == nil {
		t.Fatalf("no successful registration: %v", all[0].err)
	}
	for _, result := range all {
		if result.pkg == winner {
			if result.err != nil || !proto.Equal(result.code, winner.Manifest.Code) {
				t.Fatalf("same package got code %v and error %v", result.code, result.err)
			}
		} else {
			requireRPCError(t, result.err, codes.AlreadyExists, pb.ErrorCode_ERROR_CODE_CODE_VERSION_CONFLICT)
		}
	}

	code, err := register(winner)
	if err != nil || !proto.Equal(code, winner.Manifest.Code) {
		t.Fatalf("repeat registration: %v", err)
	}
	reordered := proto.CloneOf(winner)
	reordered.Manifest.Methods = []string{"b", "a"}
	_, err = register(reordered)
	requireRPCError(t, err, codes.AlreadyExists, pb.ErrorCode_ERROR_CODE_CODE_VERSION_CONFLICT)
	v2 := newPackage(kind, "v2", "export const x = 3;", "a")
	if _, err := register(v2); err != nil {
		t.Fatal(err)
	}

	load := func(ref *pb.CodeRef) (*pb.CodePackage, error) {
		reply, err := execution.LoadPackage(ctx, &pb.LoadPackageRequest{Code: ref})
		return reply.GetCodePackage(), err
	}
	for _, want := range []*pb.CodePackage{winner, v2, winner} {
		got, err := load(want.Manifest.Code)
		if err != nil || !proto.Equal(want, got) {
			t.Fatalf("load exact version %s: %v", want.Manifest.Code.Version, err)
		}
		if !bytes.Equal(want.Bundle, got.Bundle) {
			t.Fatal("bundle bytes changed")
		}
	}
	missing := proto.CloneOf(winner.Manifest.Code)
	missing.Sha256[0] ^= 1
	_, err = load(missing)
	requireRPCError(t, err, codes.NotFound, pb.ErrorCode_ERROR_CODE_NOT_FOUND)
	missing.Version = "missing"
	_, err = load(missing)
	requireRPCError(t, err, codes.NotFound, pb.ErrorCode_ERROR_CODE_NOT_FOUND)
	_, err = load(nil)
	requireRPCError(t, err, codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
}
