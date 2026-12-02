"""Run HTTP gateway and SDK contract checks using an external Go overlay."""

import argparse
import hashlib
import json
import platform
import subprocess
import tempfile
from pathlib import Path

REV = "baa160191bc2dafde0b1d148db1c86a913eec05a"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worktree", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    source = args.worktree.resolve()
    module = source / "routing"
    rev = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=source, text=True
    ).strip()
    status = subprocess.check_output(
        ["git", "status", "--porcelain", "--", "api", "routing"], cwd=source, text=True
    )
    if rev != REV or status:
        raise SystemExit(f"expected clean api and routing at {REV}")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    metadata = {
        "duro_revision": rev,
        "go": subprocess.check_output(["go", "version"], cwd=module, text=True).strip(),
        "system": platform.platform(),
        "python": platform.python_version(),
        "package_versions": subprocess.check_output(
            [
                "go",
                "list",
                "-m",
                "google.golang.org/grpc",
                "google.golang.org/protobuf",
            ],
            cwd=module,
            text=True,
        ).splitlines(),
        "quota_bundle_sha256": hashlib.sha256(
            (module / "e2e/fixtures/quota.js").read_bytes()
        ).hexdigest(),
    }
    (out / "environment.json").write_text(json.dumps(metadata, indent=2) + "\n")
    with tempfile.TemporaryDirectory() as temp:
        overlay = Path(temp) / "overlay.json"
        overlay.write_text(
            json.dumps(
                {
                    "Replace": {
                        str(module / "sdk/client_lab_test.go"): str(
                            Path(__file__).with_name("client_lab_test.go").resolve()
                        )
                    }
                }
            )
        )
        commands = {
            "baseline.txt": ["go", "test", "-count=1", "./internal/gateway", "./sdk"],
            "results.txt": [
                "go",
                "test",
                "-race",
                "-count=1",
                "-overlay",
                str(overlay),
                "-run",
                "^TestClientLab",
                "-v",
                "./sdk",
            ],
        }
        for name, command in commands.items():
            with (out / name).open("w") as log:
                run = subprocess.run(
                    command,
                    check=False,
                    cwd=module,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
            print((out / name).read_text(), end="", flush=True)
            run.check_returncode()


if __name__ == "__main__":
    main()
