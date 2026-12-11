"""Propagate case-level config files into every batch_* directory."""

from __future__ import annotations

import shutil
from pathlib import Path


def sync_output_spec(case_dir: Path, split_dir: Path, *, dry_run: bool) -> int:
    """Copy case config/output_spec.csv into each batch's config/output_spec.csv."""
    src = case_dir / "config" / "output_spec.csv"
    if not src.is_file():
        raise FileNotFoundError(src)

    n = 0
    for batch in sorted(split_dir.glob("batch_*")):
        if not batch.is_dir():
            continue
        dst = batch / "config" / "output_spec.csv"
        if dry_run:
            print(f"[dry-run] cp {src} -> {dst}")
        else:
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
        n += 1
    return n


def sync_file_relative(case_dir: Path, split_dir: Path, rel: str, *, dry_run: bool) -> int:
    src = case_dir / rel
    if not src.is_file():
        raise FileNotFoundError(src)
    n = 0
    for batch in sorted(split_dir.glob("batch_*")):
        if not batch.is_dir():
            continue
        dst = batch / rel
        if dry_run:
            print(f"[dry-run] cp {src} -> {dst}")
        else:
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
        n += 1
    return n