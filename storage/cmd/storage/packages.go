package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"unicode/utf8"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/duro-d/duro/storage/internal/database"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxPackageBytes = 1 << 20

func (s *storageRPC) RegisterType(ctx context.Context, req *pb.RegisterTypeRequest) (*pb.RegisterTypeResponse, error) {
	pkg, err := validatePackage(req.GetCode())
	if err != nil {
		return nil, err
	}
	code, err := database.RegisterPackage(ctx, s.db, pkg)
	if err != nil {
		return nil, databaseError(ctx, "RegisterType", err)
	}
	return &pb.RegisterTypeResponse{Code: code}, nil
}

func (s *storageRPC) LoadPackage(ctx context.Context, req *pb.LoadPackageRequest) (*pb.LoadPackageResponse, error) {
	code := req.GetCode()
	if !validCodeRef(code) {
		return nil, rpcError(codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	}
	pkg, err := database.LoadPackage(ctx, s.db, code)
	if err != nil {
		return nil, databaseError(ctx, "LoadPackage", err)
	}
	return &pb.LoadPackageResponse{CodePackage: pkg}, nil
}

func validCodeRef(code *pb.CodeRef) bool {
	return code.GetType() != "" && code.GetVersion() != "" &&
		utf8.ValidString(code.Type) && utf8.ValidString(code.Version) && len(code.Sha256) == sha256.Size
}

func validatePackage(pkg *pb.CodePackage) (*pb.CodePackage, error) {
	manifest := pkg.GetManifest()
	code := manifest.GetCode()
	if !validCodeRef(code) || len(pkg.Bundle) == 0 || !utf8.Valid(pkg.Bundle) ||
		manifest.Runtime != "javascript-v8" || manifest.Format != "esm" {
		return nil, rpcError(codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	}
	if len(pkg.Bundle)+manifestJSONSize(manifest) > maxPackageBytes {
		return nil, rpcError(codes.ResourceExhausted, pb.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED)
	}
	names := make(map[string]struct{}, len(manifest.Methods))
	for _, name := range manifest.Methods {
		if _, exists := names[name]; exists || name == "" || !utf8.ValidString(name) {
			return nil, rpcError(codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
		}
		names[name] = struct{}{}
	}
	digest := sha256.Sum256(pkg.Bundle)
	if !bytes.Equal(digest[:], code.Sha256) {
		return nil, rpcError(codes.InvalidArgument, pb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	}

	// Only v0 manifest fields define the immutable package identity.
	return &pb.CodePackage{
		Bundle: pkg.Bundle,
		Manifest: &pb.CodeManifest{
			Code:    &pb.CodeRef{Type: code.Type, Version: code.Version, Sha256: code.Sha256},
			Runtime: manifest.Runtime,
			Format:  manifest.Format,
			Methods: manifest.Methods,
		},
	}, nil
}

func manifestJSONSize(m *pb.CodeManifest) int {
	const fields = `{"type":,"version":,"runtime":,"format":,"sha256":"","methods":[]}`
	size := len(fields) + sha256.Size*2
	for _, field := range []string{m.Code.Type, m.Code.Version, m.Runtime, m.Format} {
		size += jsonStringSize(field)
	}
	for i, method := range m.Methods {
		if i > 0 {
			size++
		}
		size += jsonStringSize(method)
	}
	return size
}

// Count the compact UTF-8 JSON bytes used by serde_json, including delimiters.
func jsonStringSize(s string) int {
	size := len(s) + 2
	for i := 0; i < len(s); i++ {
		switch b := s[i]; b {
		case '"', '\\', '\b', '\t', '\n', '\f', '\r':
			size++
		default:
			if b < 0x20 {
				size += 5
			}
		}
	}
	return size
}

func rpcError(code codes.Code, detail pb.ErrorCode) error {
	s, err := status.New(code, detail.String()).WithDetails(&pb.ErrorDetail{Code: detail})
	if err != nil {
		return status.Error(codes.Internal, "ERROR_CODE_INTERNAL_ERROR")
	}
	return s.Err()
}

func databaseError(ctx context.Context, method string, err error) error {
	switch {
	case errors.Is(err, database.ErrUnconfirmed):
		return rpcError(codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	case errors.Is(err, database.ErrPackageConflict):
		return rpcError(codes.AlreadyExists, pb.ErrorCode_ERROR_CODE_CODE_VERSION_CONFLICT)
	case errors.Is(err, database.ErrPackageNotFound):
		return rpcError(codes.NotFound, pb.ErrorCode_ERROR_CODE_NOT_FOUND)
	case errors.Is(err, database.ErrPackageIntegrity), errors.Is(err, database.ErrPlacementIntegrity):
		slog.Error("storage integrity check failed", "rpc", method)
		return rpcError(codes.Internal, pb.ErrorCode_ERROR_CODE_INTERNAL_ERROR)
	default:
		var pgerr *pgconn.PgError
		if errors.As(err, &pgerr) {
			slog.Warn("storage database operation failed", "rpc", method, "sqlstate", pgerr.Code)
		}
		return rpcError(codes.Unavailable, pb.ErrorCode_ERROR_CODE_UNAVAILABLE)
	}
}
