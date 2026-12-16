#!/usr/bin/env python3
"""Exercise both Storage processes and the in-process fault hooks on disposable PostgreSQL."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile

from run import ROOT, eventually, fresh_storage, ports, request, stop


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker", type=Path, help="also run 10+10 process losses using this worker")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="duro-check-") as work:
        binary = Path(work) / "storage"
        subprocess.run(["go", "build", "-mod=readonly", "-o", binary, "./cmd/storage"],
                       cwd=ROOT / "storage", check=True)
        with fresh_storage(binary, Path(work) / "logs") as (first, container):
            pg = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip()
            dsn = f"postgres://duro:duro@{pg}/duro?sslmode=disable"
            peer, http = ports(2)
            env = {k: v for k, v in os.environ.items() if not k.startswith("DURO_STORAGE_")}
            env.update(DURO_STORAGE_DATABASE_URL=dsn, DURO_STORAGE_LISTEN=peer,
                       DURO_STORAGE_HTTP_LISTEN=http)
            server = subprocess.Popen([binary], env=env)
            try:
                eventually(lambda: request("http://" + http + "/readyz")[0] == 200)
                env.update(DURO_STORAGE_TEST_ADDRESS=first, DURO_STORAGE_TEST_PEER_ADDRESS=peer,
                           DURO_STORAGE_TEST_DATABASE_URL=dsn)
                if args.worker:
                    env["DURO_STORAGE_TEST_WORKER"] = str(args.worker.resolve(strict=True))
                subprocess.run(["go", "test", "-race", "-count=1", "-timeout=10m", "-v", "./..."],
                               cwd=ROOT / "storage", env=env, check=True)
            finally:
                stop(server)


if __name__ == "__main__":
    main()
