"""Measure real lease scans while preparing the NFR-05 set."""

import gzip
import json
import shutil
import sys
import tempfile
import time
from pathlib import Path

from lab import HERE, Lab


def run(bins, output, size, count=1):
    with tempfile.TemporaryDirectory() as tmp, gzip.open(output, "xt") as records:
        lab = Lab(Path(tmp), bins, count, "hrw")
        try:
            lab.start()
            lab.groups()
            p = lab.load("-prepare", size)
            try:
                while True:
                    data = lab.sample()
                    db = lab.database()
                    free = shutil.disk_usage(HERE).free
                    print(db["objects"], db["live"], free, flush=True)
                    print(
                        json.dumps({"data": data, "db": db, "free": free}), file=records, flush=True
                    )
                    if free < 2 * 1024**3 or db["objects"] - db["live"] > 128:
                        print("Stopped preparation at disk or lease limit")
                        break
                    if p.poll() is not None:
                        if p.returncode:
                            raise RuntimeError("create failed")
                        break
                    time.sleep(4)
            finally:
                if p.poll() is None:
                    p.terminate()
                    p.wait()
            for _ in range(12):
                time.sleep(1)
                print(json.dumps({"data": lab.sample(), "db": lab.database()}), file=records)
        finally:
            lab.close()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    run(
        Path(sys.argv[1]).resolve(),
        Path(sys.argv[2]),
        int(sys.argv[3]),
        int(sys.argv[4]) if len(sys.argv) > 4 else 1,
    )
