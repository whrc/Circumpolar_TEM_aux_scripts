#!/usr/bin/env python3
"""
Prepare a `bp batch split` directory to run the TR stage from existing SP restarts.

For every batch_* folder:
  1. Download restart-sp.nc from the matching GCS batch into batch_x/output/.
  2. Patch slurm_runner.sh so the restart file is staged into local scratch and
     dvmdostem is run with --restart-run (otherwise dvmdostem deletes its output
     directory at startup, removing the staged restart-sp.nc).
  3. Rewrite input/ch4.nc to one value per year of historic-climate.nc. dvmdostem
     indexes CH4 by transient year from the climate start year (ch4.at(iy)), so a
     record that starts later or is shorter makes every cell fail. Years before
     the CH4 record use its first value; the original is kept as ch4_original.nc.

Optionally submits every batch with sbatch (--submit).
"""
import argparse
import shutil
import subprocess
from pathlib import Path

import netCDF4 as nc
import numpy as np

RESTART_COPY_LINE = 'cp -f "$NFS_OUT"/restart*.nc "$LOCAL_OUT"/ 2>/dev/null || true'


def download_restart(batch_dir: Path, gcs_src_base: str) -> bool:
    output_dir = batch_dir / "output"
    output_dir.mkdir(parents=True, exist_ok=True)
    local_path = output_dir / "restart-sp.nc"
    if local_path.exists():
        return False

    gcs_path = f"{gcs_src_base.rstrip('/')}/{batch_dir.name}/output/restart-sp.nc"
    try:
        subprocess.run(["gsutil", "-q", "cp", gcs_path, str(local_path)],
                       check=True, capture_output=True)
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"failed to download {gcs_path}: {e.stderr.decode().strip()}")
    return True


def patch_slurm_runner(batch_dir: Path, extra_flags=("--restart-run",)) -> bool:
    runner_path = batch_dir / "slurm_runner.sh"
    if not runner_path.exists():
        raise RuntimeError(f"{runner_path} not found")

    content = runner_path.read_text()
    original = content

    if RESTART_COPY_LINE not in content:
        if "\nmpirun " not in content:
            raise RuntimeError(f"no mpirun line found in {runner_path}")
        content = content.replace(
            "\nmpirun ",
            "\n# Stage restart files into local scratch so dvmdostem can read them\n"
            f"{RESTART_COPY_LINE}\n\nmpirun ",
            1,
        )

    mpirun_cmd = content[content.index("\nmpirun "):]
    missing = [f for f in extra_flags if f not in mpirun_cmd.split()]
    if missing:
        if '-f "$LOCAL_CONFIG"' not in content:
            raise RuntimeError(f'no -f "$LOCAL_CONFIG" found in {runner_path}')
        content = content.replace('-f "$LOCAL_CONFIG"', '-f "$LOCAL_CONFIG" ' + " ".join(missing), 1)

    if content == original:
        return False
    runner_path.write_text(content)
    return True


def align_ch4_to_climate(batch_dir: Path) -> bool:
    input_dir = batch_dir / "input"
    ch4_path = input_dir / "ch4.nc"
    orig_path = input_dir / "ch4_original.nc"
    clim_path = input_dir / "historic-climate.nc"
    if not ch4_path.exists() or not clim_path.exists():
        raise RuntimeError(f"missing ch4.nc or historic-climate.nc in {input_dir}")

    with nc.Dataset(clim_path) as clim:
        t = clim["time"]
        start_year = nc.num2date(t[0], t.units, getattr(t, "calendar", "standard")).year
        n_years = len(t) // 12
    years = np.arange(start_year, start_year + n_years)

    with nc.Dataset(ch4_path) as cur:
        cur_years = cur["year"][:].astype(int)
    if len(cur_years) == n_years and cur_years[0] == start_year:
        return False

    if not orig_path.exists():
        shutil.move(ch4_path, orig_path)

    with nc.Dataset(orig_path) as src:
        src_years = src["year"][:].astype(int)
        src_vals = src["ch4"][:].astype("f4")
        data_model = src.data_model
    if years[-1] > src_years[-1]:
        print(f"[{batch_dir.name}] Warning: CH4 ends {src_years[-1]}, climate ends "
              f"{years[-1]}; padding the end with the last value")
    idx = np.clip(years - src_years[0], 0, len(src_vals) - 1)

    with nc.Dataset(ch4_path, "w", format=data_model) as out:
        out.createDimension("year", None)
        c = out.createVariable("ch4", "f4", ("year",), fill_value=np.float32(np.nan))
        y = out.createVariable("year", "i8", ("year",))
        c[:] = src_vals[idx]
        y[:] = years
    return True


def submit(batch_dir: Path) -> str:
    out = subprocess.run(["sbatch", str(batch_dir / "slurm_runner.sh")],
                         check=True, capture_output=True, text=True)
    return out.stdout.strip().split()[-1]


def batch_sort_key(p: Path):
    suffix = p.name.split("_")[-1]
    return int(suffix) if suffix.isdigit() else p.name


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("split_dir", help="Local _split directory (e.g. /mnt/.../Special_bgc_WetlandOn_NitrogenOn_split)")
    parser.add_argument("--gcs-source", required=True,
                        help="GCS split directory holding batch_*/output/restart-sp.nc "
                             "(e.g. gs://wiemip/OvershootOutput/RawOutput/Special_spin_Wetland_split)")
    parser.add_argument("--submit", action="store_true", help="sbatch each prepared batch")
    parser.add_argument("--skip", nargs="*", default=[],
                        help="Batch names to prepare but not submit (e.g. batch_0)")
    args = parser.parse_args()

    split_dir = Path(args.split_dir).resolve()
    batch_dirs = sorted((p for p in split_dir.glob("batch_*") if p.is_dir()), key=batch_sort_key)
    if not batch_dirs:
        raise SystemExit(f"No batch_* folders found in {split_dir}")
    print(f"Found {len(batch_dirs)} batches in {split_dir}")

    counts = {"restart": 0, "runner": 0, "ch4": 0}
    failed, submitted = [], []
    for b in batch_dirs:
        try:
            counts["restart"] += download_restart(b, args.gcs_source)
            counts["runner"] += patch_slurm_runner(b)
            counts["ch4"] += align_ch4_to_climate(b)
        except RuntimeError as e:
            print(f"[{b.name}] ERROR: {e}")
            failed.append(b.name)
            continue

        if args.submit and b.name not in args.skip:
            submitted.append((b.name, submit(b)))

    print(f"\nDownloaded {counts['restart']} restart files, patched {counts['runner']} "
          f"slurm_runner.sh, rewrote {counts['ch4']} ch4.nc")
    if submitted:
        print(f"Submitted {len(submitted)} jobs: {submitted[0][1]}..{submitted[-1][1]}")
    if failed:
        raise SystemExit(f"{len(failed)} batches failed preparation: {', '.join(failed)}")


if __name__ == "__main__":
    main()
