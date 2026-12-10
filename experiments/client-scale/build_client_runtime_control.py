#!/usr/bin/env python3
"""Prepare a GOMAXPROCS=1 client control from the existing experiment binaries."""

import argparse
import json
from pathlib import Path
import shutil
import sys
import tempfile

sys.dont_write_bytecode = True
from build_limit_control import checksum

WRAPPER = """#!/bin/sh
export GOMAXPROCS=1
exec "${0%/*}/loadgen.native" "$@"
"""


def build(reference, dest):
    if dest.exists():
        raise FileExistsError(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    names = {"router": "router", "mock": "mock", "loadgen": "loadgen.native"}
    with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
        stage = Path(temp) / "bin"
        stage.mkdir()
        original = {name: checksum(reference / name) for name in names}
        for name, copy in names.items():
            shutil.copy2(reference / name, stage / copy)
        wrapper = stage / "loadgen"
        wrapper.write_text(WRAPPER)
        wrapper.chmod(0o755)
        prepared = {path.name: checksum(path) for path in stage.iterdir()}
        if any(original[name] != prepared[copy] for name, copy in names.items()):
            raise RuntimeError("copied binaries differ from their reference")
        provenance = dict(reference_binary_sha256=original, binary_sha256=prepared,
                          copies=names, wrapper=WRAPPER, generator_env={"GOMAXPROCS": "1"})
        journal = stage / "memento" / "provenance.json"
        journal.parent.mkdir()
        journal.write_text(json.dumps(provenance, indent=2, sort_keys=True) + "\n")
        stage.rename(dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference-bin", type=Path, required=True)
    parser.add_argument("--bin", type=Path, required=True, help="new directory for the client control")
    args = parser.parse_args()
    build(args.reference_bin.resolve(), args.bin.resolve())
