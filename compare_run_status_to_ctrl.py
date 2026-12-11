#!/usr/bin/env python3
"""
Compare per-cell run completion (run_status == 100) vs a ctrl reference.

Legacy wetland splits use batch_*/batch_info.json for (min_y, max_y, min_x, max_x)
and batch_*/input/run-mask.nc + batch_*/output/run_status.nc with dims (Y, X).

Usage (local or gs:// paths; gsutil is used to copy small .nc files to a temp dir):

  python compare_run_status_to_ctrl.py \\
    --ctrl gs://wiemip/SimulationOuput/RawOutput/ctrl/Special_ctrl_WetlandOn_NitrogenOn_split \\
    --other gs://wiemip/SimulationOuput/RawOutput/ukesm_cou/Special_cou_ukesm_WetlandOn_NitrogenOn_split

  python compare_run_status_to_ctrl.py --ctrl /path/to/ctrl_split --other /path/to/cou_split

Requires: netCDF4, numpy (and gsutil for gs:// inputs).
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import netCDF4 as nc
import numpy as np

BATCH_RE = re.compile(r"^batch_(\d+)$")
STATUS_SUCCESS = 100


def _is_remote_str(s: str) -> bool:
    return s.startswith("gs://")


def resolve_split_dir(path_str: str) -> Path:
    """Local Path, or temp copy of a gs:// split (metadata only not copied)."""
    path_str = path_str.rstrip("/")
    if _is_remote_str(path_str):
        tmp = Path(tempfile.mkdtemp(prefix="rs_cmp_"))
        (tmp / ".remote_root").write_text(path_str + "/\n")
        return tmp
    p = Path(path_str)
    if not p.is_dir():
        raise FileNotFoundError(p)
    return p.resolve()


def _remote_root(split_work: Path) -> str | None:
    tag = split_work / ".remote_root"
    return tag.read_text().strip() if tag.is_file() else None


def _gsutil_m_cp_three(root: str, batch_name: str, local_batch: Path) -> None:
    """Copy batch_info.json, input/run-mask.nc, output/run_status.nc to mirrored paths."""
    root = root.rstrip("/")
    prefix = f"{root}/{batch_name}/"
    local_batch.mkdir(parents=True, exist_ok=True)
    (local_batch / "input").mkdir(exist_ok=True)
    (local_batch / "output").mkdir(exist_ok=True)
    pairs = [
        (f"{prefix}batch_info.json", local_batch / "batch_info.json"),
        (f"{prefix}input/run-mask.nc", local_batch / "input" / "run-mask.nc"),
        (f"{prefix}output/run_status.nc", local_batch / "output" / "run_status.nc"),
    ]

    def cp_one(src: str, dst: Path) -> None:
        subprocess.run(["gsutil", "-q", "cp", src, str(dst)], check=True, timeout=300)

    # run_status may be missing
    cp_one(pairs[0][0], pairs[0][1])
    cp_one(pairs[1][0], pairs[1][1])
    try:
        cp_one(pairs[2][0], pairs[2][1])
    except subprocess.CalledProcessError:
        pass


def prefetch_remote_split(split_work: Path, batch_names: list[str], workers: int) -> None:
    """Download only batch_info + run-mask + run_status for each batch (parallel)."""
    remote = _remote_root(split_work)
    if not remote:
        return
    root = remote.rstrip("/")

    def one(bn: str) -> tuple[str, str | None]:
        lb = split_work / bn
        try:
            _gsutil_m_cp_three(root, bn, lb)
            return bn, None
        except subprocess.CalledProcessError as e:
            return bn, str(e)

    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        futs = [ex.submit(one, bn) for bn in batch_names]
        for fut in as_completed(futs):
            bn, err = fut.result()
            if err:
                print(f"[WARN] prefetch {bn}: {err}")


def gather_batch(split_work: Path, batch_name: str) -> Path:
    """Return path to batch_dir (local or materialized under split_work)."""
    remote = _remote_root(split_work)
    local_batch = split_work / batch_name
    if remote:
        # Prefetch should have populated these; avoid per-call gsutil.
        return local_batch
    return split_work / batch_name


def list_batches(split_work: Path) -> list[str]:
    remote = _remote_root(split_work)
    if remote:
        out = subprocess.run(
            ["gsutil", "ls", remote.rstrip("/") + "/"],
            capture_output=True,
            text=True,
            check=True,
        )
        names = []
        for line in out.stdout.splitlines():
            line = line.rstrip("/")
            name = Path(line).name
            if BATCH_RE.match(name):
                names.append(name)
        return sorted(names, key=lambda n: int(BATCH_RE.match(n).group(1)))
    return sorted(
        (p.name for p in split_work.iterdir() if p.is_dir() and BATCH_RE.match(p.name)),
        key=lambda n: int(BATCH_RE.match(n).group(1)),
    )


def load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text())


def batch_slice(info: dict[str, Any]) -> tuple[int, int, int, int]:
    y0, y1 = int(info["min_y"]), int(info["max_y"]) + 1
    x0, x1 = int(info["min_x"]), int(info["max_x"]) + 1
    return y0, y1, x0, x1


def read_run_mask_run(path: Path) -> np.ndarray:
    with nc.Dataset(path) as ds:
        return np.ma.filled(ds["run"][:], 0)


def read_run_status(path: Path) -> np.ndarray | None:
    if not path.is_file():
        return None
    with nc.Dataset(path) as ds:
        return np.ma.filled(ds["run_status"][:], -9999).astype(np.int32)


def build_global_flags(
    split_work: Path,
    batches: list[str],
) -> tuple[np.ndarray, np.ndarray, np.ndarray, int, int]:
    """
    Returns (active, success100, has_run_status_file, gy, gx) each shaped (gy, gx).

    For active cells in a batch, ``has_run_status_file`` is True only when
    ``output/run_status.nc`` exists and was read for that batch.
    """
    gy = gx = None
    for bn in batches:
        bdir = gather_batch(split_work, bn)
        info_path = bdir / "batch_info.json"
        if not info_path.is_file():
            continue
        info = load_json(info_path)
        gy = int(info["global_Y"])
        gx = int(info["global_X"])
        break
    if gy is None:
        raise RuntimeError("Could not determine global_Y/global_X")

    active = np.zeros((gy, gx), dtype=bool)
    success = np.zeros((gy, gx), dtype=bool)
    has_file = np.zeros((gy, gx), dtype=bool)

    for bn in batches:
        bdir = gather_batch(split_work, bn)
        info_path = bdir / "batch_info.json"
        if not info_path.is_file():
            continue
        info = load_json(info_path)
        y0, y1, x0, x1 = batch_slice(info)
        rm = bdir / "input" / "run-mask.nc"
        rs = bdir / "output" / "run_status.nc"
        if not rm.is_file():
            raise FileNotFoundError(rm)
        active_tile = read_run_mask_run(rm) > 0
        active[y0:y1, x0:x1] |= active_tile

        if not rs.is_file():
            continue
        st = read_run_status(rs)
        if st is None:
            continue
        if st.shape != active_tile.shape:
            raise ValueError(
                f"{bn}: run_status shape {st.shape} vs mask {active_tile.shape}"
            )
        ok_tile = (st == STATUS_SUCCESS) & active_tile
        success[y0:y1, x0:x1] |= ok_tile
        has_file[y0:y1, x0:x1] |= active_tile

    return active, success, has_file, gy, gx


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--ctrl",
        required=True,
        help="Reference split (ctrl), local path or gs://...",
    )
    ap.add_argument(
        "--other",
        required=True,
        help="Split to compare (e.g. COU), local path or gs://...",
    )
    ap.add_argument(
        "--csv",
        action="store_true",
        help="Print per-batch CSV header line + rows",
    )
    ap.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Parallel gsutil prefetches for gs:// splits (default: 8)",
    )
    args = ap.parse_args()

    ctrl_w = resolve_split_dir(args.ctrl)
    oth_w = resolve_split_dir(args.other)

    try:
        b_ctrl = list_batches(ctrl_w)
        b_oth = list_batches(oth_w)
        print(f"Prefetching {len(b_ctrl)} ctrl batches...")
        prefetch_remote_split(ctrl_w, b_ctrl, args.workers)
        print(f"Prefetching {len(b_oth)} other batches...")
        prefetch_remote_split(oth_w, b_oth, args.workers)
        common = sorted(set(b_ctrl) & set(b_oth), key=lambda n: int(n.split("_")[1]))
        if not common:
            raise SystemExit("No common batch_* between ctrl and --other")

        # --- per-batch table (ctrl vs other on shared active mask from ctrl batch files)
        if args.csv:
            print(
                "batch,ctrl_active,ctrl_ok,ctrl_bad,oth_active,oth_ok,oth_bad,oth_missing_file"
            )

        ctrl_bad_batches = []
        oth_bad_batches = []

        for bn in common:
            cdir = gather_batch(ctrl_w, bn)
            odir = gather_batch(oth_w, bn)
            cinfo = load_json(cdir / "batch_info.json")
            oinfo = load_json(odir / "batch_info.json")
            if batch_slice(cinfo) != batch_slice(oinfo):
                print(
                    f"WARN {bn}: batch_info slice differs ctrl {batch_slice(cinfo)} vs other {batch_slice(oinfo)}"
                )

            cmask = read_run_mask_run(cdir / "input" / "run-mask.nc") > 0
            omask = read_run_mask_run(odir / "input" / "run-mask.nc") > 0
            cst = read_run_status(cdir / "output" / "run_status.nc")
            ost = read_run_status(odir / "output" / "run_status.nc")

            ca = int(cmask.sum())
            oa = int(omask.sum())
            if cst is None:
                cok, cbad = 0, ca
            else:
                cok = int(((cst == STATUS_SUCCESS) & cmask).sum())
                cbad = ca - cok
            if ost is None:
                ook, obad = 0, oa
                miss_file = True
            else:
                ook = int(((ost == STATUS_SUCCESS) & omask).sum())
                obad = oa - ook
                miss_file = False

            if cbad > 0:
                ctrl_bad_batches.append(bn)
            if obad > 0 or miss_file:
                oth_bad_batches.append(bn)

            if args.csv:
                print(
                    f"{bn},{ca},{cok},{cbad},{oa},{ook},{obad},{1 if miss_file else 0}"
                )

        # --- global gap: ctrl success but other not success on cells active in both
        print("\nBuilding global grids (may download many small files)...")
        act_c, suc_c, _has_rs_c, gy, gx = build_global_flags(ctrl_w, common)
        act_o, suc_o, has_rs_o, gy2, gx2 = build_global_flags(oth_w, common)
        if (gy, gx) != (gy2, gx2):
            raise SystemExit(f"global_Y/X mismatch: ctrl ({gy},{gx}) vs other ({gy2},{gx2})")

        both_active = act_c & act_o
        gap = both_active & suc_c & (~suc_o)
        n_gap = int(gap.sum())
        # Gap breakdown: missing run_status vs present but not 100
        gap_no_status = gap & (~has_rs_o)
        gap_not100 = gap & has_rs_o & (~suc_o)
        print(
            f"  of which missing output/run_status.nc (active cell): {int(gap_no_status.sum())}"
        )
        print(f"  of which run_status present but not all 100: {int(gap_not100.sum())}")
        n_ctrl_only_active = int((act_c & ~act_o).sum())
        n_oth_only_active = int((act_o & ~act_c).sum())

        print(f"\nGlobal grid: Y={gy}, X={gx}")
        print(f"Active cells ctrl: {int(act_c.sum())}, other: {int(act_o.sum())}")
        print(f"Intersection active: {int(both_active.sum())}")
        print(
            f"Cells ctrl completed (100) & other did not, on shared active: {n_gap}"
        )
        print(f"(Mask mismatch) active ctrl-only: {n_ctrl_only_active}, other-only: {n_oth_only_active}")

        if n_gap > 0 and n_gap <= 500:
            ys, xs = np.nonzero(gap)
            print("\nGap cells (row col) [0-based y x]:")
            for i in range(min(n_gap, 200)):
                print(f"  {ys[i]} {xs[i]}")
            if n_gap > 200:
                print(f"  ... and {n_gap - 200} more")

        print(f"\nBatches with any ctrl incomplete: {len(ctrl_bad_batches)}")
        print(f"Batches with any other incomplete or missing run_status: {len(oth_bad_batches)}")
        if oth_bad_batches:
            print("Other problematic batches:", ", ".join(oth_bad_batches[:40]))
            if len(oth_bad_batches) > 40:
                print(f"  ... +{len(oth_bad_batches) - 40} more")

    finally:
        for w in (ctrl_w, oth_w):
            r = _remote_root(w)
            if r and w.is_dir():
                shutil.rmtree(w, ignore_errors=True)


if __name__ == "__main__":
    main()
