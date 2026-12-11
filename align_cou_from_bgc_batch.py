#!/usr/bin/env python3
"""Align COU batch files with BGC for the same batch on GCS.

Copies BGC ``input/run-mask.nc`` onto the COU batch and overwrites COU
``output/restart-sp.nc`` and ``output/restart-tr.nc`` with BGC restart values on
every cell where that BGC run-mask is active (batch-local Y,X).

Use when staging left NaNs or wrong masks while BGC completed successfully.

Default is dry-run (files built under a temp dir, not uploaded). Use ``--apply``
to ``gsutil cp`` results to the COU prefix.

Example::

  python3 align_cou_from_bgc_batch.py \\
    --gcs-root gs://wiemip/SimulationOuput/RawOutput \\
    --bgc-rel bgc/Special_bgc_WetlandOn_NitrogenOn_split \\
    --cou-rel ukesm_cou/Special_cou_ukesm_WetlandOn_NitrogenOn_split \\
    --batches 31 --apply
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
import tempfile
from pathlib import Path

import netCDF4 as nc
import numpy as np

RESTART_NAMES = ("restart-sp.nc", "restart-tr.nc")
RUN_VAR = "run"


def gsutil_cp(src: str, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["gsutil", "-q", "cp", src, str(dst)], check=True)


def gsutil_cp_upload(local: Path, dst_gs: str) -> None:
    subprocess.run(["gsutil", "-q", "cp", str(local), dst_gs], check=True)


def _spatial_dim_indices(var: nc.Variable) -> tuple[int, int] | None:
    dims = var.dimensions
    iy = next((i for i, d in enumerate(dims) if d.upper() == "Y"), None)
    ix = next((i for i, d in enumerate(dims) if d.upper() == "X"), None)
    if iy is None or ix is None:
        return None
    return iy, ix


def _load_active_run_mask(path: Path) -> np.ndarray:
    with nc.Dataset(path) as ds:
        run = np.ma.filled(ds.variables[RUN_VAR][:], 0)
    while run.ndim > 2:
        run = run[0]
    return np.asarray(run > 0, dtype=bool)


def patch_restart_from_bgc(
    bgc_path: Path, cou_path: Path, active: np.ndarray, out_path: Path
) -> tuple[int, int]:
    """Copy COU file, then set variables from BGC at cells where ``active`` is True.

    Returns (n_cells_patched, n_vars_skipped_shape).
    """
    shutil.copy2(cou_path, out_path)
    n_skip = 0
    n_cells = int(active.sum())

    with nc.Dataset(bgc_path) as sb, nc.Dataset(out_path, "a") as dw:
        shared = set(sb.variables) & set(dw.variables)
        for name in shared:
            if name == RUN_VAR:
                continue
            sv, dv = sb.variables[name], dw.variables[name]
            if sv.shape != dv.shape or sv.dtype != dv.dtype:
                n_skip += 1
                continue
            pos = _spatial_dim_indices(sv)
            if pos is None:
                continue
            iy, ix = pos
            b = np.asarray(sv[:])
            d = np.asarray(dv[:])
            perm = [iy, ix] + [i for i in range(b.ndim) if i not in (iy, ix)]
            inv_perm = np.argsort(perm)
            b_t = np.transpose(b, perm)
            d_t = np.transpose(d, perm)
            if b_t.shape[:2] != active.shape:
                n_skip += 1
                continue
            for y, x in zip(*np.nonzero(active)):
                d_t[y, x, ...] = b_t[y, x, ...]
            d_out = np.transpose(d_t, inv_perm)
            dv[:] = d_out

    return n_cells, n_skip


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--gcs-root", required=True)
    ap.add_argument("--bgc-rel", required=True, help="Path under gcs-root to BGC split")
    ap.add_argument("--cou-rel", required=True, help="Path under gcs-root to COU split")
    ap.add_argument("--batches", nargs="+", type=int, required=True)
    ap.add_argument(
        "--apply",
        action="store_true",
        help="Upload fixed run-mask and restarts to COU on GCS (default: dry-run)",
    )
    args = ap.parse_args()
    root = args.gcs_root.rstrip("/")
    bgc_base = f"{root}/{args.bgc_rel.rstrip('/')}"
    cou_base = f"{root}/{args.cou_rel.rstrip('/')}"

    for bi in args.batches:
        b = f"batch_{bi}"
        print("=" * 60)
        print(b)
        with tempfile.TemporaryDirectory(prefix="align_cou_") as tmp:
            td = Path(tmp)
            bgc_rm = td / "bgc_run-mask.nc"
            cou_rm = td / "cou_run-mask.nc"
            gsutil_cp(f"{bgc_base}/{b}/input/run-mask.nc", bgc_rm)
            gsutil_cp(f"{cou_base}/{b}/input/run-mask.nc", cou_rm)

            active = _load_active_run_mask(bgc_rm)
            n_b = int(active.sum())
            cr = _load_active_run_mask(cou_rm)
            n_c = int(cr.sum())
            print(f"  run-mask active: BGC={n_b} COU={n_c} (before)")

            fixed_rm = td / "run-mask.nc"
            shutil.copy2(bgc_rm, fixed_rm)

            for rf in RESTART_NAMES:
                bgc_r = td / f"bgc_{rf}"
                cou_r = td / f"cou_{rf}"
                out_r = td / f"fixed_{rf}"
                gsutil_cp(f"{bgc_base}/{b}/output/{rf}", bgc_r)
                gsutil_cp(f"{cou_base}/{b}/output/{rf}", cou_r)
                n_cell, n_skip = patch_restart_from_bgc(bgc_r, cou_r, active, out_r)
                print(f"  {rf}: wrote BGC values on {n_cell} cells ({n_skip} vars skipped mismatch)")

            if not args.apply:
                print("  dry-run: no gsutil upload (pass --apply)")
                continue

            gsutil_cp_upload(fixed_rm, f"{cou_base}/{b}/input/run-mask.nc")
            for rf in RESTART_NAMES:
                gsutil_cp_upload(td / f"fixed_{rf}", f"{cou_base}/{b}/output/{rf}")
            print(f"  uploaded -> {cou_base}/{b}/")

    print("done.")


if __name__ == "__main__":
    main()
