"""Pack only benchmark traces and summaries, compressing repeated metric names once."""

import gzip
import io
import sys
import tarfile
from pathlib import Path


def add(archive, path, relative):
    if path.suffix == ".gz":
        data = gzip.decompress(path.read_bytes())
        relative = relative.with_suffix("")
    else:
        data = path.read_bytes()
    info = tarfile.TarInfo(relative.as_posix())
    info.size = len(data)
    archive.addfile(info, io.BytesIO(data))


def pack(root, output):
    with tarfile.open(output, "w:xz", preset=5) as archive:
        for folder in (
            "base",
            "after",
            "final/after",
            "long/base",
            "long/after",
            "hot/base",
            "hot/after",
            "large/after",
            "retry/base",
            "retry/after",
            "owner/after",
        ):
            for path in sorted((root / folder).glob("*/*")):
                if path.name in {"done.json", "prepare.jsonl", "plan.json"} and path.is_file():
                    add(archive, path, path.relative_to(root))
                if not path.is_dir() or not (
                    (path.parent / "done.json").is_file() or (path / "diagnostic.json").is_file()
                ):
                    continue
                for file in sorted(path.iterdir()):
                    if file.name in {
                        "monitor.jsonl.gz",
                        "config.json",
                        "stats.json",
                        "verified.json",
                        "diagnostic.json",
                    } or file.name.endswith(".csv.gz"):
                        add(archive, file, file.relative_to(root))
        for name in ("scale.gz", "scale-opt.gz"):
            path = root / name
            if path.exists():
                add(archive, path, Path(name).with_suffix(".jsonl.gz"))


if __name__ == "__main__":
    pack(Path(sys.argv[1]), Path(sys.argv[2]))
