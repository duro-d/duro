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


def pack(cases, raw, output):
    if output.exists():
        raise FileExistsError(output)
    raw = raw.resolve(strict=True)
    with tempfile.NamedTemporaryFile(dir=output.parent) as temp:
        with gzip.GzipFile(filename="", fileobj=temp, mode="wb", mtime=0) as zipped:
            with tarfile.open(fileobj=zipped, mode="w|") as archive:
                for case in cases:
                    base = Path(case.phase, case.name)
                    summary = add_file(archive, raw, base / "summary.json")
                    if summary["mode"] != case.mode:
                        raise ValueError(f"{case.key}: manifest mode differs from the measurement")
                    add_file(archive, raw, base / "seconds.json")
                    if case.mode in ("open", "closed"):
                        for name in ("config.json", *GATEWAY_FILES, "samples.jsonl.gz"):
                            add_file(archive, raw, base / name)
                        warmup_audit = base / "warmup" / "audit.json"
                        if (raw / warmup_audit).exists():
                            add_file(archive, raw, warmup_audit)
                    count = 0 if case.services in ("direct", "0") else int(case.services)
                    if summary.get("services", 0) != count:
                        raise ValueError(f"{case.key}: manifest service layout differs from the measurement")
                    for i in range(count):
                        for name in CLIENT_FILES:
                            add_file(archive, raw, base / "services" / f"s{i:02d}" / name)
        temp.flush()
        os.link(temp.name, output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="new .tar.gz file")
    args = parser.parse_args()
    pack(parse_manifest(args.manifest, re.compile(".*")), args.raw, args.output)
