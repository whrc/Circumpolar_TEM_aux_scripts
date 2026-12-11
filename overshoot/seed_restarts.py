"""Seed restart-sp.nc / restart-tr.nc from GCS or a local parent split."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Callable

LogFn = Callable[[str], None]


def batch_ids(split_dir: Path) -> list[int]:
    out: list[int] = []
    for p in split_dir.iterdir():
        if p.is_dir() and p.name.startswith("batch_"):
            out.append(int(p.name.split("_", 1)[1]))
    return sorted(out)


def set_restart_from(config_path: Path, restart_path: Path, dry_run: bool) -> None:
    with config_path.open() as fh:
        cfg = json.load(fh)
    cfg.setdefault("IO", {})["restart_from"] = restart_path.resolve().as_posix()
    if dry_run:
        return
    with config_path.open("w") as fh:
        json.dump(cfg, fh, indent=4)
        fh.write("\n")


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


def seed_from_gcs(
    target_split: Path,
    *,
    gcs_parent_root: str,
    restart_file: str,
    dry_run: bool,
    log: LogFn | None = None,
) -> tuple[int, int]:
    """Returns (ok_count, total_batches)."""
    log = log or print
    target = target_split.resolve()
    ids = batch_ids(target)
    if not ids:
        raise FileNotFoundError(f"no batch_* under {target}")

    gcs = gcs_parent_root.rstrip("/")
    ok = miss = 0
    for bid in ids:
        name = f"batch_{bid}"
        src = f"{gcs}/{name}/output/{restart_file}"
        dst = target / name / "output" / restart_file
        cfg = target / name / "config" / "config.js"
        if not cfg.is_file():
            log(f"[skip] {name}: no config.js")
            miss += 1
            continue
        if not gsutil_cp(src, dst, dry_run):
            log(f"[miss] {name}: {src}")
            miss += 1
            continue
        set_restart_from(cfg, dst, dry_run)
        ok += 1
    log(f"GCS seed: {ok}/{len(ids)} ok, missing={miss}, file={restart_file}")
    return ok, len(ids)


def seed_from_local_parent(
    target_split: Path,
    parent_split: Path,
    *,
    restart_file: str,
    dry_run: bool,
    log: LogFn | None = None,
) -> tuple[int, int]:
    log = log or print
    target = target_split.resolve()
    parent = parent_split.resolve()
    if not parent.is_dir():
        raise FileNotFoundError(parent)

    parent_batches = {p.name: p for p in parent.iterdir() if p.is_dir() and p.name.startswith("batch_")}
    ok = err = 0
    for batch in sorted(target.iterdir(), key=lambda p: p.name):
        if not batch.is_dir() or not batch.name.startswith("batch_"):
            continue
        src_batch = parent_batches.get(batch.name)
        if src_batch is None:
            log(f"[err] {batch.name}: no matching parent batch")
            err += 1
            continue
        src = src_batch / "output" / restart_file
        dst = batch / "output" / restart_file
        cfg = batch / "config" / "config.js"
        if not src.is_file():
            log(f"[err] {batch.name}: missing {src}")
            err += 1
            continue
        if not cfg.is_file():
            log(f"[err] {batch.name}: missing config.js")
            err += 1
            continue
        log(f"{batch.name}: {src.name} -> {dst}")
        if not dry_run:
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
        set_restart_from(cfg, dst, dry_run)
        ok += 1

    total = len(batch_ids(target))
    log(f"Local seed: {ok}/{total} ok, errors={err}")
    return ok, total


def warn_batch_count_mismatch(target_split: Path, parent_split: Path | None, gcs_ref_batches: int | None, log: LogFn) -> None:
    n = len(batch_ids(target_split))
    if parent_split and parent_split.is_dir():
        np = len(batch_ids(parent_split))
        if n != np:
            log(
                f"WARNING: target has {n} batches but local parent {parent_split} has {np}. "
                "Restart batch-index alignment may be wrong."
            )
    if gcs_ref_batches is not None and n != gcs_ref_batches:
        log(
            f"WARNING: target has {n} batches but spin reference has {gcs_ref_batches}. "
            "Use --cells-per-batch 100 for overshoot (production spin uses 188 batches)."
        )


def main() -> int:
    import argparse

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--target-split", type=Path, required=True)
    ap.add_argument("--restart-file", required=True, help="restart-sp.nc or restart-tr.nc")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--gcs-parent-root", help="GCS split root, e.g. gs://wiemip/.../Special_spin_FireOn")
    g.add_argument("--parent-split", type=Path, help="Local parent split directory")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    if args.gcs_parent_root:
        ok, total = seed_from_gcs(
            args.target_split,
            gcs_parent_root=args.gcs_parent_root,
            restart_file=args.restart_file,
            dry_run=args.dry_run,
        )
    else:
        ok, total = seed_from_local_parent(
            args.target_split,
            args.parent_split,
            restart_file=args.restart_file,
            dry_run=args.dry_run,
        )
    return 0 if ok == total else 1


if __name__ == "__main__":
    raise SystemExit(main())