import gzip
import hashlib
import json
import sys
from datetime import datetime
from pathlib import Path

SEGMENTS = {
    "train": ("2004-02-28", "2004-03-10"),
    "val": ("2004-03-10", "2004-03-14"),
    "canary": ("2004-03-14", "2004-03-17"),
    "stream": ("2004-03-17", "2004-03-24"),
}


def event_ts(line: str):
    try:
        d, t = line.split(" ")[:2]
        return datetime.fromisoformat(f"{d} {t}").replace(tzinfo=None)
    except ValueError:
        return None


def main(src: str, out_dir: str) -> None:
    rows = []
    with open(src) as f:
        for i, line in enumerate(f):
            line = line.rstrip("\n")
            rows.append((event_ts(line) or datetime.max, i, line))
    rows.sort()
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    manifest = {}
    for name, (lo, hi) in SEGMENTS.items():
        lo_dt, hi_dt = (
            datetime.fromisoformat(v).replace(tzinfo=None) for v in (lo, hi)
        )
        lines = [line for ts, _, line in rows if lo_dt <= ts < hi_dt]
        data = ("\n".join(lines) + "\n").encode()
        with (
            open(out / f"{name}.txt.gz", "wb") as fh,
            gzip.GzipFile(fileobj=fh, mode="wb", mtime=0) as gz,
        ):
            gz.write(data)
        manifest[name] = {
            "from": lo,
            "to": hi,
            "rows": len(lines),
            "sha256": hashlib.sha256(data).hexdigest(),
        }
    unassigned = sum(1 for ts, _, _ in rows if ts == datetime.max)
    manifest["_unparseable_timestamp_rows"] = unassigned
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main(*sys.argv[1:3])
