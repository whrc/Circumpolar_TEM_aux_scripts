#!/usr/bin/env python3
"""Compare BGC vs COU restart NetCDFs for same batch (batch_info + run-mask aligned).

Uses gsutil cp to temp files. Reports structure match and difference stats on
active run-mask cells (intersection of both masks).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

import netCDF4 as nc
import numpy as np

RESTART_FILES = ("restart-sp.nc", "restart-tr.nc")
RUN_MASK_VAR = "run"


def gsutil_cp(gs_url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["gsutil", "-q", "cp", gs_url, str(dest)], check=True)


def load_split_pair(gcs_root: str, bgc_rel: str, cou_rel: str, batch: int) -> Path:
    tmp = Path(tempfile.mkdtemp(prefix="rst_cmp_"))
    b = f"batch_{batch}"
    base_bgc = f"{gcs_root.rstrip('/')}/{bgc_rel}/{b}"
    base_cou = f"{gcs_root.rstrip('/')}/{cou_rel}/{b}"
    gsutil_cp(f"{base_bgc}/batch_info.json", tmp / "bgc_batch_info.json")
    gsutil_cp(f"{base_cou}/batch_info.json", tmp / "cou_batch_info.json")
    gsutil_cp(f"{base_bgc}/input/run-mask.nc", tmp / "bgc_run_mask.nc")
    gsutil_cp(f"{base_cou}/input/run-mask.nc", tmp / "cou_run_mask.nc")
    for rf in RESTART_FILES:
        gsutil_cp(f"{base_bgc}/output/{rf}", tmp / f"bgc_{rf}")
        gsutil_cp(f"{base_cou}/output/{rf}", tmp / f"cou_{rf}")
    return tmp


def _mask_active(path: Path) -> np.ndarray:
    with nc.Dataset(path) as ds:
        run = np.asarray(ds.variables[RUN_MASK_VAR][:])
    while run.ndim > 2:
        run = run[0]
    return np.isfinite(run) & (run == 1)


def _spatial_dim_indices(var: nc.Variable) -> tuple[int, int] | None:
    """Return (iy, ix) indices for Y/X dimensions (dvmdostem uses Y, X)."""
    dims = var.dimensions
    iy = next((i for i, d in enumerate(dims) if d.upper() == "Y"), None)
    ix = next((i for i, d in enumerate(dims) if d.upper() == "X"), None)
    if iy is None or ix is None:
        return None
    return iy, ix


def compare_var(ds_a: nc.Dataset, ds_b: nc.Dataset, name: str, active: np.ndarray) -> dict:
    if name not in ds_a.variables or name not in ds_b.variables:
        return {"var": name, "skip": "missing in one file"}
    va, vb = ds_a.variables[name], ds_b.variables[name]
    if va.shape != vb.shape:
        return {"var": name, "error": f"shape {va.shape} vs {vb.shape}"}
    a = np.asarray(va[:])
    b = np.asarray(vb[:])
    idx = _spatial_dim_indices(va)
    if idx is None:
        return {"var": name, "skip": "no Y/X dimensions"}
    iy, ix = idx
    if a.shape[iy] != active.shape[0] or a.shape[ix] != active.shape[1]:
        return {
            "var": name,
            "error": f"spatial {a.shape[iy]}x{a.shape[ix]} vs mask {active.shape}",
        }
    # Put Y, X first so we can broadcast the 2-D mask over trailing layers/pft/etc.
    perm = [iy, ix] + [i for i in range(a.ndim) if i not in (iy, ix)]
    a_t = np.transpose(a, perm)
    b_t = np.transpose(b, perm)
    ny, nx = active.shape
    if a_t.shape[:2] != (ny, nx):
        return {"var": name, "error": "transpose shape mismatch"}
    mask_shape = (ny, nx) + (1,) * (a_t.ndim - 2)
    mask_full = np.broadcast_to(active.reshape(mask_shape), a_t.shape)
    ok = mask_full & np.isfinite(a_t) & np.isfinite(b_t)
    n = int(ok.sum())
    if n == 0:
        return {"var": name, "n": 0}
    diff = np.abs(a_t.astype(np.float64) - b_t.astype(np.float64))
    d = diff[ok]
    return {
        "var": name,
        "n": n,
        "max_abs": float(np.max(d)),
        "mean_abs": float(np.mean(d)),
        "median_abs": float(np.median(d)),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gcs-root", default="gs://wiemip/SimulationOuput/RawOutput")
    ap.add_argument(
        "--bgc-rel",
        default="bgc/Special_bgc_WetlandOn_NitrogenOn_split",
        help="Path under gcs-root to BGC split",
    )
    ap.add_argument("--cou-rel", required=True, help="Path under gcs-root to COU split")
    ap.add_argument("--batches", nargs="+", type=int, default=[31, 38, 39])
    args = ap.parse_args()

    for batch in args.batches:
        print(f"\n{'='*60}\nbatch_{batch}")
        tmp = load_split_pair(args.gcs_root, args.bgc_rel, args.cou_rel, batch)
        try:
            bgc_info = json.loads((tmp / "bgc_batch_info.json").read_text())
            cou_info = json.loads((tmp / "cou_batch_info.json").read_text())
            keys = ("min_y", "max_y", "min_x", "max_x", "global_Y", "global_X")
            bi = {k: bgc_info[k] for k in keys}
            ci = {k: cou_info[k] for k in keys}
            if bi != ci:
                print(f"  batch_info MISMATCH:\n    BGC {bi}\n    COU {ci}")
            else:
                print(f"  batch_info OK: {bi}")

            m_bgc = _mask_active(tmp / "bgc_run_mask.nc")
            m_cou = _mask_active(tmp / "cou_run_mask.nc")
            if m_bgc.shape != m_cou.shape:
                print(f"  run-mask shape MISMATCH {m_bgc.shape} vs {m_cou.shape}")
            else:
                n_b, n_c = int(m_bgc.sum()), int(m_cou.sum())
                n_both = int((m_bgc & m_cou).sum())
                print(
                    f"  run-mask: active BGC={n_b} COU={n_c} intersection={n_both}"
                )
            active = m_bgc & m_cou
            if active.sum() == 0:
                print("  No overlapping active cells — skip restart compare")
                continue

            for rf in RESTART_FILES:
                p_a = tmp / f"bgc_{rf}"
                p_b = tmp / f"cou_{rf}"
                print(f"  --- {rf} ---")
                with nc.Dataset(p_a) as ds_a, nc.Dataset(p_b) as ds_b:
                    if ds_a.variables.keys() != ds_b.variables.keys():
                        ka = set(ds_a.variables.keys()) - set(ds_a.dimensions.keys())
                        kb = set(ds_b.variables.keys()) - set(ds_b.dimensions.keys())
                        print(f"    data var keys differ: only A {ka-kb} only B {kb-ka}")
                    data_vars = [
                        v
                        for v in ds_a.variables
                        if v not in ds_a.dimensions and v in ds_b.variables
                    ]
                    for v in sorted(data_vars)[:50]:  # cap output
                        st = compare_var(ds_a, ds_b, v, active)
                        if "error" in st:
                            print(f"    {v}: ERROR {st['error']}")
                        elif st.get("n") == 0:
                            print(f"    {v}: no overlapping finite values")
                        else:
                            print(
                                f"    {v}: n={st['n']} max_abs={st['max_abs']:.6g} "
                                f"mean_abs={st['mean_abs']:.6g}"
                            )
                    if len(data_vars) > 50:
                        print(f"    ... ({len(data_vars)} variables total, truncated)")
        finally:
            import shutil

            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
