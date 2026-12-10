#!/usr/bin/env python3
"""Archive the measurements needed to audit and summarize the cases in a manifest."""

import argparse
import gzip
import io
import json
import os
from pathlib import Path
import re
import sys
import tarfile
import tempfile

sys.dont_write_bytecode = True
from replay import parse_manifest

CLIENT_FILES = ("summary.json", "seconds.json")
GATEWAY_FILES = ("audit.json", "metrics-before.prom", "metrics-after.prom")
SAMPLE_FIELDS = ("elapsed_s", "stage", "processes", "service_processes")
CONFIG_FIELDS = (
    "binary_sha256", "driver_sha256", "cap", "clients", "docker", "duration",
    "etcd_image", "git", "go", "logical_cpus", "max_lag", "mock_lease", "mode",
    "nofile_soft_hard", "objects", "period", "platform", "policy", "profile", "python",
    "seed", "service_group", "services", "started_unix_s", "starting_quota", "warmup", "workers",
)


def compact_samples(path):
    stream = io.BytesIO()
    with gzip.open(path, "rt", encoding="utf-8") as source, gzip.GzipFile(
        fileobj=stream, mode="wb", mtime=0
    ) as zipped:
        for line in source:
            sample = json.loads(line)
            fields = {k: sample[k] for k in SAMPLE_FIELDS if k in sample}
            zipped.write((json.dumps(fields, separators=(",", ":")) + "\n").encode())
    return stream.getvalue()


def add_file(archive, raw, relative):
    path = raw / relative
    if path.resolve(strict=True) != path or not path.is_file():
        raise ValueError(f"{relative}: expected a regular file under the raw root")
    if path.name == "samples.jsonl.gz":
        data = compact_samples(path)
    elif path.name == "config.json":
        config = json.loads(path.read_bytes())
        fields = {k: config[k] for k in CONFIG_FIELDS if k in config}
        data = (json.dumps(fields, sort_keys=True, indent=2) + "\n").encode()
    else:
        data = path.read_bytes()
    member = tarfile.TarInfo(relative.as_posix())
    member.size = len(data)
    archive.addfile(member, io.BytesIO(data))
    if path.name == "summary.json":
        return json.loads(data)


def pack(cases, raw, output, unmeasured_warmups=False):
    if output.exists():
        raise FileExistsError(output)
    raw = raw.resolve(strict=True)
    with tempfile.NamedTemporaryFile(dir=output.parent) as temp:
        with gzip.GzipFile(filename="", fileobj=temp, mode="wb", mtime=0) as zipped:
            with tarfile.open(fileobj=zipped, mode="w|") as archive:
                for case in cases:
                    base = Path(case.phase, case.name)
                    stage = base
                    if unmeasured_warmups:
                        if case.mode not in ("open", "closed") or (raw / base / "summary.json").exists():
                            raise ValueError(f"{case.key}: expected a fixture stopped before measurement")
                        stage = base / "warmup"
                    summary = add_file(archive, raw, stage / "summary.json")
                    if summary["mode"] != case.mode:
                        raise ValueError(f"{case.key}: manifest mode differs from the measurement")
                    add_file(archive, raw, stage / "seconds.json")
                    if case.mode in ("open", "closed"):
                        add_file(archive, raw, base / "config.json")
                        for name in (*GATEWAY_FILES, "samples.jsonl.gz"):
                            add_file(archive, raw, stage / name)
                        warmup_audit = base / "warmup" / "audit.json"
                        if not unmeasured_warmups and (raw / warmup_audit).exists():
                            add_file(archive, raw, warmup_audit)
                    count = 0 if case.services in ("direct", "0") else int(case.services)
                    if summary.get("services", 0) != count:
                        raise ValueError(f"{case.key}: manifest service layout differs from the measurement")
                    for i in range(count):
                        for name in CLIENT_FILES:
                            add_file(archive, raw, stage / "services" / f"s{i:02d}" / name)
        temp.flush()
        os.link(temp.name, output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="new .tar.gz file")
    parser.add_argument("--unmeasured-warmups", action="store_true",
                        help="package the warmup of each aborted case from a separate manifest")
    args = parser.parse_args()
    pack(parse_manifest(args.manifest, re.compile(".*")), args.raw, args.output, args.unmeasured_warmups)
