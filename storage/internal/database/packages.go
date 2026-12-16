package database

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	pb "github.com/duro-d/duro/api/gen/go/duro/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

var (
	ErrPackageConflict  = errors.New("code version already registered with different contents")
	ErrPackageNotFound  = errors.New("exact package not found")
	ErrPackageIntegrity = errors.New("package integrity check failed")
)

// packageKey hashes two length-prefixed UTF-8 fields for the unique index.
// The full fields are checked on every hit before any package is returned.
func packageKey(code *pb.CodeRef) [sha256.Size]byte {
	h := sha256.New()
	for _, field := range []string{code.Type, code.Version} {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		h.Write(size[:])
		h.Write([]byte(field))
	}
	var key [sha256.Size]byte
	h.Sum(key[:0])
	return key
}

func RegisterPackage(ctx context.Context, db *pgxpool.Pool, pkg *pb.CodePackage) (*pb.CodeRef, error) {
	code := pkg.Manifest.Code
	key := packageKey(code)
	manifest, err := proto.Marshal(pkg.Manifest)
	if err != nil {
		return nil, ErrPackageIntegrity
	}
	err = beginStorageTx(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {

		result, err := tx.Exec(ctx, `
		INSERT INTO packages (type, version, identity_hash, sha256, manifest, bundle)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (identity_hash) DO NOTHING`,
			[]byte(code.Type), []byte(code.Version), key[:], code.Sha256, manifest, pkg.Bundle)
		if err != nil {
			return err
		}
		if result.RowsAffected() == 0 {
			// In Read Committed the next statement sees the concurrent winner.
			stored, err := findPackage(ctx, tx, code)
			if errors.Is(err, ErrPackageNotFound) {
				return ErrPackageIntegrity
			}
			if err != nil {
				return err
			}
			if !bytes.Equal(stored.Manifest.Code.Sha256, code.Sha256) ||
				!proto.Equal(stored.Manifest, pkg.Manifest) || !bytes.Equal(stored.Bundle, pkg.Bundle) {
				return ErrPackageConflict
			}
			code = stored.Manifest.Code
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return code, nil
}

func LoadPackage(ctx context.Context, db *pgxpool.Pool, code *pb.CodeRef) (*pb.CodePackage, error) {
	var stored *pb.CodePackage
	err := beginStorageTx(ctx, db, pgx.TxOptions{}, func(tx pgx.Tx) error {
		var err error
		stored, err = findPackage(ctx, tx, code)
		if err != nil {
			return err
		}
		if !bytes.Equal(stored.Manifest.Code.Sha256, code.Sha256) {
			return ErrPackageNotFound
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return stored, nil
}

type packageQueryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func findPackage(ctx context.Context, db packageQueryer, code *pb.CodeRef) (*pb.CodePackage, error) {
	key := packageKey(code)
	var pkgType, version, digest, manifest, bundle []byte
	err := db.QueryRow(ctx, `
		SELECT type, version, sha256, manifest, bundle FROM packages WHERE identity_hash = $1`,
		key[:]).Scan(&pkgType, &version, &digest, &manifest, &bundle)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPackageNotFound
	}
	if err != nil {
		return nil, err
	}
	if string(pkgType) != code.Type || string(version) != code.Version {
		return nil, ErrPackageIntegrity
	}

	stored := &pb.CodeManifest{}
	if err := proto.Unmarshal(manifest, stored); err != nil {
		return nil, ErrPackageIntegrity
	}
	hash := sha256.Sum256(bundle)
	ref := stored.GetCode()
	if ref.GetType() != code.Type || ref.GetVersion() != code.Version ||
		!bytes.Equal(ref.GetSha256(), digest) || !bytes.Equal(digest, hash[:]) {
		return nil, ErrPackageIntegrity
	}
	return &pb.CodePackage{Manifest: stored, Bundle: bundle}, nil
}
