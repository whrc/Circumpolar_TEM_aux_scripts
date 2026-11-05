#!/usr/bin/env python3
"""
Remap per-batch restart files from a split run with a different batch layout
into the batches of a `bp batch split` directory.

Source batches are described by batch_x/batch_info.json
({"min_y", "max_y", "min_x", "max_x"}, inclusive global indices) and
batch_x/input/run-mask.nc. Target batches are described by the split's
batch_layout.json ({"blocks": [[y0, y1, x0, x1], ...]}, end-exclusive).

Every active target cell must be active in exactly one source batch; values
for those cells are copied variable by variable. Inactive cells keep the
values of the template file.

The source split is read from a local mirror containing, per batch:
  batch_x/batch_info.json, batch_x/run-mask.nc, batch_x/run_status.nc,
  batch_x/<restart name>

Source cells whose run_status is not success (e.g. timeouts) have empty restart
data, which makes dvmdostem segfault for the whole batch. Such cells are an
error unless --mask-incomplete is given, in which case they are switched off in
the target run-mask.nc (original kept as run-mask_original.nc). Likewise, active
target cells that no source batch covers are an error unless --mask-missing.
"""
import argparse
import json
import shutil
from pathlib import Path

import netCDF4 as nc
import numpy as np


STATUS_SUCCESS = 100


def load_sources(src_dir: Path, restart_name: str, grid_shape):
    owner = np.full(grid_shape, -1, dtype=int)
    status = np.full(grid_shape, -9999, dtype=int)
    sources = []
    for d in sorted(p for p in src_dir.glob("batch_*") if p.is_dir()):
        info = json.loads((d / "batch_info.json").read_text())
        y0, x0 = info["min_y"], info["min_x"]
        with nc.Dataset(d / "run-mask.nc") as m:
            mask = np.ma.filled(m["run"][:], 0) > 0
        if mask.shape != (info["max_y"] - y0 + 1, info["max_x"] - x0 + 1):
            raise RuntimeError(f"{d.name}: run-mask shape {mask.shape} does not match batch_info.json")
        ys, xs = np.nonzero(mask)
        clash = owner[ys + y0, xs + x0] >= 0
        if clash.any():
            raise RuntimeError(f"{d.name}: {int(clash.sum())} active cells also active in another source batch")
        owner[ys + y0, xs + x0] = len(sources)
        with nc.Dataset(d / "run_status.nc") as s:
            status[ys + y0, xs + x0] = np.ma.filled(s["run_status"][:], -9999)[ys, xs]
        sources.append({"name": d.name, "path": d / restart_name, "y0": y0, "x0": x0})
    return owner, status, sources


def mask_out_cells(run_mask_path: Path, ys, xs):
    backup = run_mask_path.with_name("run-mask_original.nc")
    if not backup.exists():
        shutil.copy2(run_mask_path, backup)
    with nc.Dataset(run_mask_path, "a") as m:
        run = m["run"][:]
        run[ys, xs] = 0
        m["run"][:] = run


def remap(split_dir, src_dir, restart_name="restart-sp.nc", mask_incomplete=False,
          mask_missing=False, batches=None):
    """Write <restart_name> into every target batch's output/ folder.

    Returns {batch_index: {"cells": n_written, "masked": [(gy, gx, reason), ...]}}.
    Batches left without active cells get no restart file (cells == 0).
    """
    split_dir = Path(split_dir).resolve()
    src_dir = Path(src_dir).resolve()
    blocks = json.loads((split_dir / "batch_layout.json").read_text())["blocks"]

    first_info = json.loads(next(src_dir.glob("batch_*/batch_info.json")).read_text())
    owner, status, sources = load_sources(src_dir, restart_name,
                                          (first_info["global_Y"], first_info["global_X"]))

    src_handles = {}
    def src(i):
        if i not in src_handles:
            src_handles[i] = nc.Dataset(sources[i]["path"])
        return src_handles[i]

    report = {}
    try:
        for bi, (y0, y1, x0, x1) in enumerate(blocks):
            if batches is not None and bi not in batches:
                continue
            bdir = split_dir / f"batch_{bi}"
            run_mask_path = bdir / "input" / "run-mask.nc"
            with nc.Dataset(run_mask_path) as m:
                mask = np.ma.filled(m["run"][:], 0) > 0
            if mask.shape != (y1 - y0, x1 - x0):
                raise RuntimeError(f"batch_{bi}: run-mask shape {mask.shape} != layout block {(y1 - y0, x1 - x0)}")
            ys, xs = np.nonzero(mask)
            gys, gxs = ys + y0, xs + x0
            own = owner[gys, gxs]

            missing = own < 0
            incomplete = ~missing & (status[gys, gxs] != STATUS_SUCCESS)
            if missing.any() and not mask_missing:
                raise RuntimeError(f"batch_{bi}: {int(missing.sum())} active cells have no source restart")
            if incomplete.any() and not mask_incomplete:
                cells = ", ".join(f"({y},{x}) status {status[y, x]}"
                                  for y, x in zip(gys[incomplete], gxs[incomplete]))
                raise RuntimeError(f"batch_{bi}: source run did not succeed for global cells {cells}")

            drop = missing | incomplete
            masked = [(int(y), int(x), "no source restart") for y, x in zip(gys[missing], gxs[missing])]
            masked += [(int(y), int(x), f"source status {status[y, x]}")
                       for y, x in zip(gys[incomplete], gxs[incomplete])]
            if drop.any():
                mask_out_cells(run_mask_path, ys[drop], xs[drop])
                print(f"batch_{bi}: masked out {int(drop.sum())} cells: "
                      + ", ".join(f"({y},{x}) {r}" for y, x, r in masked))
                ys, xs, gys, gxs, own = (a[~drop] for a in (ys, xs, gys, gxs, own))

            report[bi] = {"cells": int(len(ys)), "masked": masked}
            if len(ys) == 0:
                print(f"batch_{bi}: no active cells left, no restart written")
                continue

            out_path = bdir / "output" / restart_name
            out_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = out_path.with_suffix(".nc.tmp")
            build_target(tmp_path, src(int(own[0])), mask.shape)

            with nc.Dataset(tmp_path, "a") as out:
                for name, var in out.variables.items():
                    data = var[:]
                    for si in np.unique(own):
                        sel = own == si
                        s = sources[si]
                        src_data = src(int(si)).variables[name][:]
                        data[ys[sel], xs[sel], ...] = src_data[gys[sel] - s["y0"], gxs[sel] - s["x0"], ...]
                    var[:] = data
            shutil.move(tmp_path, out_path)
            print(f"batch_{bi}: {len(ys)} cells from {len(np.unique(own))} source batches")
    finally:
        for h in src_handles.values():
            h.close()
    return report


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("split_dir", help="Target bp split directory (has batch_layout.json)")
    ap.add_argument("src_dir", help="Local mirror of the source split (see module docstring)")
    ap.add_argument("--restart-name", default="restart-sp.nc")
    ap.add_argument("--mask-incomplete", action="store_true",
                    help="Switch off target cells whose source run did not succeed")
    ap.add_argument("--mask-missing", action="store_true",
                    help="Switch off target cells that no source batch covers")
    ap.add_argument("--batches", nargs="*", type=int,
                    help="Only process these target batch indices (default: all)")
    args = ap.parse_args()

    report = remap(args.split_dir, args.src_dir, args.restart_name,
                   args.mask_incomplete, args.mask_missing, args.batches)
    written = sum(1 for r in report.values() if r["cells"])
    total = sum(r["cells"] for r in report.values())
    print(f"Wrote {written} restart files covering {total} active cells")


def build_target(path: Path, template: nc.Dataset, shape):
    """Create an empty restart file shaped like `template` but with Y, X = shape."""
    with nc.Dataset(path, "w", format=template.data_model) as out:
        out.setncatts({k: template.getncattr(k) for k in template.ncattrs()})
        for name, dim in template.dimensions.items():
            size = {"Y": shape[0], "X": shape[1]}.get(name, len(dim))
            out.createDimension(name, None if dim.isunlimited() else size)
        for name, var in template.variables.items():
            fill = var.getncattr("_FillValue") if "_FillValue" in var.ncattrs() else None
            v = out.createVariable(name, var.dtype, var.dimensions, fill_value=fill)
            v.setncatts({k: var.getncattr(k) for k in var.ncattrs() if k != "_FillValue"})


if __name__ == "__main__":
    main()
