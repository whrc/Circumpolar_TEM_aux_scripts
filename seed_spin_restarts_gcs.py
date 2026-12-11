#!/usr/bin/env python3
"""Copy restart-sp.nc from a GCS spin split into a local historic split (batch index match)."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

RESTART = "restart-sp.nc"


def batch_ids(split_dir: Path) -> list[int]:
    out: list[int] = []
    for p in split_dir.iterdir():
        if p.is_dir() and p.name.startswith("batch_"):
            out.append(int(p.name.split("_", 1)[1]))
    return sorted(out)


def gsutil_cp(src: str, dst: Path, dry_run: bool) -> bool:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dry_run:
        print(f"[dry-run] gsutil cp {src} {dst}")
        return True
    r = subprocess.run(["gsutil", "-q", "cp", src, dst.as_posix()], capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stderr.strip(), file=sys.stderr)
        return False
    return True


def set_restart_from(config_path: Path, restart_path: Path, dry_run: bool) -> None:
    with config_path.open() as fh:
        cfg = json.load(fh)
    cfg.setdefault("IO", {})["restart_from"] = restart_path.resolve().as_posix()
    if dry_run:
        return
    with config_path.open("w") as fh:
        json.dump(cfg, fh, indent=4)
        fh.write("\n")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--target-split", type=Path, required=True, help="Historic split root with batch_N/")
    ap.add_argument(
        "--gcs-spin-root",
        default="gs://wiemip/OvershootOutput/RawOutput/Special_spin_FireOn",
        help="GCS path to Special_spin_FireOn split root",
    )
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    target = args.target_split.expanduser().resolve()
    if not target.is_dir():
        print(f"ERROR: missing target split: {target}", file=sys.stderr)
        return 1

    ids = batch_ids(target)
    if not ids:
        print(f"ERROR: no batch_* under {target}", file=sys.stderr)
        return 1

    gcs = args.gcs_spin_root.rstrip("/")
    ok = miss_cfg = miss_tgt = 0
    for bid in ids:
        name = f"batch_{bid}"
        src = f"{gcs}/{name}/output/{RESTART}"
        dst = target / name / "output" / RESTART
        cfg = target / name / "config" / "config.js"
        if not cfg.is_file():
            miss_cfg += 1
            print(f"[skip] {name}: no config.js")
            continue
        if not gsutil_cp(src, dst, args.dry_run):
            miss_tgt += 1
            print(f"[miss] {name}: {src}")
            continue
        set_restart_from(cfg, dst, args.dry_run)
        ok += 1
        if bid % 25 == 0 or bid == ids[-1]:
            print(f"  seeded through {name} ({ok} ok)")

    print(f"Done: {ok}/{len(ids)} copies; gcs missing={miss_tgt}; no config={miss_cfg}")
    return 0 if ok == len(ids) else 1


if __name__ == "__main__":
    raise SystemExit(main())