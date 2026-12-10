#!/usr/bin/env python3
"""Build a router with 512 admission slots for the client-scale control."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
BASE = "baa160191bc2dafde0b1d148db1c86a913eec05a"
HANDLER = "routing/internal/gateway/handler.go"
OLD = b"\tif cfg.MaxRequests <= 0 {\n\t\tcfg.MaxRequests = 256\n\t}"
NEW = OLD.replace(b"256", b"512")


def output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build(reference, dest):
    subprocess.run(["git", "diff", "--exit-code", "--quiet", BASE, "--", "routing", "api"], cwd=ROOT, check=True)
    if output("git", "ls-files", "--others", "--exclude-standard", "--", "routing", "api"):
        raise ValueError("unexpected untracked files under routing/ or api/")
    original = (ROOT / HANDLER).read_bytes()
    if original != subprocess.check_output(["git", "show", f"{BASE}:{HANDLER}"], cwd=ROOT) or original.count(OLD) != 1:
        raise ValueError(f"{HANDLER} must match {BASE} and contain the 256-slot default once")
    if dest.exists():
        raise FileExistsError(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
        work = Path(temp)
        overlay = work / "overlay.json"
        patched = work / "handler.go"
        patched.write_bytes(original.replace(OLD, NEW))
        overlay.write_text(json.dumps({"Replace": {str(ROOT / HANDLER): str(patched)}}))
        binaries = work / "bin"
        binaries.mkdir()
        cmd = ["go", "build", "-overlay", str(overlay), "-o", str(binaries / "router"), "./cmd/router"]
        subprocess.run(cmd, cwd=ROOT / "routing", check=True)
        for name in ("mock", "loadgen"):
            shutil.copy2(reference / name, binaries / name)

        names = ("router", "mock", "loadgen")
        source_hashes = {name: checksum(reference / name) for name in names}
        built_hashes = {name: checksum(binaries / name) for name in names}
        if source_hashes["router"] == built_hashes["router"] or any(
            source_hashes[name] != built_hashes[name] for name in ("mock", "loadgen")
        ):
            raise RuntimeError("expected only the router binary to differ")
        provenance = dict(
            source_revision=BASE, checkout_revision=output("git", "rev-parse", "HEAD"),
            source=HANDLER, original_sha256=checksum(ROOT / HANDLER), overlay_sha256=checksum(patched),
            original=OLD.decode(), replacement=NEW.decode(), go=output("go", "version"),
            build_cwd="routing", build_argv=["go", "build", "-overlay", "overlay.json", "-o", "bin/router", "./cmd/router"],
            reference_binary_sha256=source_hashes, binary_sha256=built_hashes,
            reference_router_build_info=output("go", "version", "-m", str(reference / "router")).splitlines()[1:],
            router_build_info=output("go", "version", "-m", str(binaries / "router")).splitlines()[1:],
        )
        (binaries / "provenance.json").write_text(json.dumps(provenance, indent=2) + "\n")
        binaries.rename(dest)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference-bin", type=Path, required=True, help="directory with the baseline router, mock and loadgen")
    parser.add_argument("--bin", type=Path, required=True, help="new directory for the control binaries and provenance")
    args = parser.parse_args()
    build(args.reference_bin.resolve(), args.bin.resolve())


if __name__ == "__main__":
    main()
