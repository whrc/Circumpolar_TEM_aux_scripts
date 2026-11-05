#!/usr/bin/env python3
"""
Summary plots for merged dvmdostem output (<split>/all_merged/*.nc).

One page per variable: map of the first year, map of the last year, and the
spatial mean (+/- 1 std) of the annual series. Data are read one year at a
time, so memory stays small even for monthly per-layer files.

Reductions:
  pft dimension     summed
  layer dimension   summed for carbon/nitrogen stocks and fluxes (units g/m2...),
                    top layer otherwise (temperature, moisture, thickness)
  monthly files     annual sum for "/month" fluxes, annual mean otherwise
"""
import argparse
import warnings
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import netCDF4 as nc  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.backends.backend_pdf import PdfPages  # noqa: E402

SKIP_VARS = {"lat", "lon", "time", "x", "y", "albers_conical_equal_area"}
warnings.filterwarnings("ignore", message="Mean of empty slice")
warnings.filterwarnings("ignore", message="Degrees of freedom <= 0")
warnings.filterwarnings("ignore", message="All-NaN slice")


def _reduce_extra(data, dims, units):
    """Collapse pft/layer axes of a (time, y, x, ...) block to (time, y, x)."""
    label = ""
    for ax in sorted((i for i, d in enumerate(dims) if d not in ("time", "y", "x")), reverse=True):
        if dims[ax] == "layer" and not units.startswith("g/m2"):
            data = np.take(data, 0, axis=ax)
            label = " (top layer)"
        else:
            data = np.nansum(data, axis=ax)
            label = f" (sum over {dims[ax]})"
    return data, label


def annual_series(path):
    """Return (name, units, label, years array (n, y, x)) for a merged file."""
    with nc.Dataset(path) as ds:
        name = next(k for k in ds.variables if k not in SKIP_VARS and k not in ds.dimensions)
        var = ds[name]
        var.set_auto_mask(True)
        units = getattr(var, "units", "")
        dims = var.dimensions
        if dims[:3] != ("time", "y", "x"):
            order = [dims.index(d) for d in ("time", "y", "x")] + [i for i, d in enumerate(dims) if d not in ("time", "y", "x")]
        else:
            order = None
        tax = dims.index("time")
        nt = var.shape[tax]
        step = 12 if "_monthly_" in path.name else 1
        is_flux = units.endswith("/month")
        dims_o = tuple(dims[i] for i in order) if order is not None else dims

        # Read whole compression chunks along time (re-reading a chunk for every
        # year decompresses it many times), capped at ~1 GB per read.
        chunking = var.chunking()
        tchunk = chunking[tax] if isinstance(chunking, list) else step
        per_step = var.size // nt * 8
        block = max(step, min(tchunk, (1 << 30) // max(per_step, 1)) // step * step)

        years, label = [], ""
        n_full = nt - nt % step
        for b0 in range(0, n_full, block):
            idx = [slice(None)] * len(dims)
            idx[tax] = slice(b0, min(b0 + block, n_full))
            big = np.ma.filled(var[tuple(idx)].astype("f8"), np.nan)
            if order is not None:
                big = np.transpose(big, order)
            if big.ndim > 3:
                all_nan = np.all(np.isnan(big), axis=tuple(range(3, big.ndim)))
                big, label = _reduce_extra(big, dims_o, units)
                big[all_nan] = np.nan
            for t0 in range(0, big.shape[0], step):
                blk = big[t0:t0 + step]
                if step > 1:
                    cell_nan = np.all(np.isnan(blk), axis=0)
                    blk = np.nansum(blk, axis=0) if is_flux else np.nanmean(blk, axis=0)
                    blk[cell_nan] = np.nan
                else:
                    blk = blk[0]
                years.append(blk.astype("f4"))
    agg = ("annual sum" if is_flux else "annual mean") if step > 1 else "yearly"
    if step > 1 and is_flux:
        units = units[: -len("/month")] + "/yr"
    return name, units, f"{label} [{agg}]", np.stack(years)


def plot_variable(path, title_prefix=""):
    name, units, label, data = annual_series(path)
    mean = np.nanmean(data, axis=(1, 2))
    std = np.nanstd(data, axis=(1, 2))
    vmin, vmax = np.nanpercentile(data[[0, -1]], [2, 98]) if np.isfinite(data[[0, -1]]).any() else (0, 1)

    fig, axes = plt.subplots(1, 3, figsize=(16, 4.8))
    for ax, i, t in ((axes[0], 0, "first year"), (axes[1], -1, "last year")):
        im = ax.imshow(data[i], origin="lower", aspect="auto", cmap="viridis", vmin=vmin, vmax=vmax)
        ax.set_title(f"{name} {t}")
        ax.set_xlabel("x")
        ax.set_ylabel("y")
        fig.colorbar(im, ax=ax, label=units)
    yrs = np.arange(len(mean))
    axes[2].plot(yrs, mean, color="b")
    axes[2].fill_between(yrs, mean - std, mean + std, color="b", alpha=0.2)
    axes[2].set_xlabel("year of run")
    axes[2].set_ylabel(units)
    axes[2].set_title("spatial mean +/- 1 std")
    fig.suptitle(f"{title_prefix}{path.name}: {name}{label}")
    fig.tight_layout()
    return fig


def make_pdf(merged_dir, out_pdf=None, variables=None, title=""):
    merged_dir = Path(merged_dir)
    out_pdf = Path(out_pdf) if out_pdf else merged_dir / "summary_plots.pdf"
    files = sorted(f for f in merged_dir.glob("*.nc") if f.name[0].isupper())
    if variables:
        files = [f for f in files if f.name.split("_")[0] in variables]
    if not files:
        raise SystemExit(f"no matching merged files in {merged_dir}")
    tmp = out_pdf.with_suffix(".pdf.tmp")
    with PdfPages(tmp) as pdf:
        for f in files:
            try:
                fig = plot_variable(f, title)
            except Exception as e:  # one bad file should not lose the whole PDF
                print(f"  [skip] {f.name}: {e}")
                continue
            pdf.savefig(fig)
            plt.close(fig)
            print(f"  plotted {f.name}", flush=True)
    tmp.replace(out_pdf)
    print(f"Plots saved in {out_pdf}")
    return out_pdf


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("merged_dir", help="Folder with merged files, e.g. <split>/all_merged")
    ap.add_argument("-o", "--output", help="PDF path (default <merged_dir>/summary_plots.pdf)")
    ap.add_argument("--vars", nargs="*", help="Only these variables (e.g. ALD GPP NPP); default all")
    args = ap.parse_args()
    make_pdf(args.merged_dir, args.output, args.vars, title=f"{Path(args.merged_dir).resolve().parent.name}: ")


if __name__ == "__main__":
    main()
