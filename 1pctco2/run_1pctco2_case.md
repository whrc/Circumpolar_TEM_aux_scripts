# Running a WIEMIP 1pctCO2 case end to end

`run_1pctco2_case.py` (in `~/Circumpolar_TEM_aux_scripts/1pctco2/`) takes a case from the input CSV all the way to merged output and summary plots.
It uses the helpers in the same folder: `prepare_split_run.py`, `remap_split_restarts.py`, `merge_batches.py` and `plot_merged.py`.
To set up the whole environment on a new account or cluster, see [Setting up from scratch](#setting-up-from-scratch) at the end.

Already run with this workflow (Nov 2026), all 51 batches / 1279 cells successful, uploaded under `_split_rerun`:
`Special_bgc_WetlandOn`, `Special_cou_gfdl_WetlandOn`, `Special_cou_ipsl_WetlandOn`
(restarts from `ctrl/Special_ctrl_WetlandOn_split`, `--nfeed false`, `-t 150`).

## Quick start

```bash
tmux new -s bgc      # monitoring runs for hours; keep it in tmux or nohup
python3 ~/Circumpolar_TEM_aux_scripts/1pctco2/run_1pctco2_case.py Special_bgc_WetlandOn \
  --output-path /mnt/exacloud/$USER/Special_bgc_WetlandOn_split_rerun \
  --restart-src gs://wiemip/SimulationOuput/RawOutput/ctrl/Special_ctrl_WetlandOn_split \
  --nfeed false \
  --dvm-args "--restart-run -p 0 -e 0 -s 0 -t 150 -n 0" \
  --upload
```

Recommended first pass: add `--dry-run` (stops after patching, nothing submitted), inspect one batch, then submit a
single test batch with `--only-batches 0`, and finally run the same command without those flags.

## Paths

| Option | Default | Meaning |
|---|---|---|
| `--output-path` / `--output_path` | `/mnt/exacloud/$USER/<case>_split` | Run folder; relative paths go under `/mnt/exacloud/$USER` |
| `--input-path` | `/mnt/exacloud/$USER/<case>` | Inputs copied from GCS by the setup step |
| `--restart-src` | required for `stage` | GCS split folder with `batch_*/output/restart-sp.nc` |
| `--upload` / `--upload-to` | off | GCS destination (see below) |

The run folder contains:
- `batch_*/`, `batch_layout.json` and `logs/`, written by `bp`.
- `_restart_src/`, a mirror of the source restarts. It is not uploaded.
- `masked_cells.txt`, `workflow_state.json` and `workflow.log`.
- `all_merged/`, which holds the merged files and `summary_plots.pdf`.

If the folder already has batches but no `workflow_state.json`, the script refuses to run unless you pass `--force`.

### Upload destination

`--upload` sends the run folder to `<gcs-root>/<experiment folder>/<output folder name>`. `--gcs-root` defaults to `gs://wiemip/SimulationOuput/RawOutput`, and the experiment folder comes from the case name:

| Case name contains | Folder |
|---|---|
| `_spin_` / `_ctrl_` / `_bgc_` / `_rad` | `spin` / `ctrl` / `bgc` / `rad` |
| `_cou_<model>_` or `_<model>_cou_` (model gfdl, ipsl, ukesm) | `<model>_cou` |

For example, `Special_cou_gfdl_WetlandOn` with `--output-path .../Special_cou_gfdl_WetlandOn_split` goes to
`gs://wiemip/SimulationOuput/RawOutput/gfdl_cou/Special_cou_gfdl_WetlandOn_split`. `--upload-to gs://...` overrides
the derived folder, and the output folder name is still appended. The resolved destination is printed at startup.

## Steps

| Step | What it does |
|---|---|
| `setup` | `dvmdostem-wiemip/setup_1pctCO2_sim_files.py --simulation <case>`. Skipped when every input in the CSV row already exists. |
| `split` | `bp batch split -i <input> -b <output> <--split-args> --p/--e/--s/--t/--n` (years taken from `--dvm-args`). `--split-args` defaults to `--split-mode rect --cells-per-batch 32 --min-cells-per-batch 16 --cmt0-filter --no-max-cmt -sp compute --mpi-ranks 15 --localscratch`. Note that `bp` deletes any existing `batch_N` folders. |
| `stage` | Mirrors `batch_info.json`, `input/run-mask.nc`, `output/run_status.nc` and `output/restart-sp.nc` of every source batch into `_restart_src/`, then remaps them onto the new layout cell by cell. A bp-style source with `batch_layout.json` works too. |
| `patch` | Per batch: `slurm_runner.sh` copies the restart into local scratch and gets the extra `--dvm-args` flags (`--restart-run`); `config.js` gets `stage_settings.<stage>.nfeed` for every stage with more than 0 years; `ch4.nc` is aligned to the climate years. |
| `submit` | `sbatch` for every batch still marked pending. Job IDs go to `workflow_state.json`. |
| `monitor` | Every `--poll` seconds (default 300) checks squeue/sacct and `run_status.nc`, and resubmits failed batches (details below). |
| `merge` | `python3 1pctco2/merge_batches.py -b <output> --no-restore` writes `all_merged/`. |
| `plot` | `1pctco2/plot_merged.py` writes `all_merged/summary_plots.pdf`: one page per variable with first-year and last-year maps and the spatial mean +/- 1 std of the annual series. PFT axes are summed; layer axes are summed for g/m2 stocks and fluxes, otherwise the top layer is shown; monthly fluxes become annual sums and other monthly variables annual means. `--plot-vars ALD GPP ...` limits the pages. Expect ~20 min and ~3 GB for all 34 files. |
| `upload` | `gsutil -m rsync -r -x '^_restart_src/.*' <output> <destination>`, only with `--upload` or `--upload-to`. |

### Monitoring and resubmission

- A batch is done when its job is COMPLETED and every active cell in `run_status.nc` is 100.
- PENDING, RUNNING and REQUEUED jobs (including Slurm's automatic NODE_FAIL requeue) are left alone.
- A batch is resubmitted when the job ends FAILED, TIMEOUT, NODE_FAIL, OUT_OF_MEMORY or CANCELLED, or when it is COMPLETED but `run_status.nc` is missing or has cells that are not 100.
  - Before resubmitting, `output/` is emptied except for `restart-sp.nc`, and the old logs are kept as `logs/batch-N.attemptK.{out,err}`.
  - After `--max-retries` resubmits (default 3) the batch is marked failed and the script stops before merging.
- `--allow-failed-cells` accepts COMPLETED batches that have a few bad cells instead of resubmitting them.
- `--retry-failed` gives batches that were marked failed a fresh set of retries.
- To merge anyway, run with `--from-step merge`.

## Resuming and re-running

- Re-run the same command at any time. Finished steps are skipped, and submit/monitor pick up from the per-batch state, so after a logout just start it again.
- `--from-step <step>` forces that step and every later one, for example `--from-step merge` after fixing batches by hand.
- `--only-step <step>` runs a single step, for example `--only-step upload`.
- `--only-batches 0 3` limits submit and monitor to those batches and stops after monitoring (no merge on a subset).

## Why each fix is needed

- **`--restart-run`:** without it, dvmdostem deletes its output directory at startup (`TEM.cpp`), which removes the staged `restart-sp.nc`. The TR stage then fails every cell with "Exception from netcdf: No such file or directory".
- **Restart staged into scratch:** the localscratch runner points `output_dir` at node-local disk, so `restart-sp.nc` has to be copied from `batch_N/output/` into `$LOCAL_OUT` before `mpirun`.
- **CH4 alignment:** `Climate.cpp` reads `ch4.at(iy)`, indexed from the climate's start year. `ch4.nc` covers 1901–2024 while the climate covers 1850–2000, which caused `vector::_M_range_check` errors and misaligned values. The aligned file has one value per climate year: years before 1901 take the 1901 value and the record is cut at 2000. The original is kept as `input/ch4_original.nc`.
- **Masking cells without a usable restart:** source cells that timed out (status -5) or failed have empty restarts, and one such cell segfaults dvmdostem for the whole batch (`SoilParent_Env::set_state_from_restartdata`).
  - Those cells, and any cells no source batch covers, are switched off in `input/run-mask.nc` (the original is kept as `run-mask_original.nc`) and listed in `masked_cells.txt`.
  - Batches left with no active cells are marked skipped.
- **Restart remapping:** older splits (such as `ctrl/Special_ctrl_WetlandOn_split`) use per-batch `batch_info.json` boundaries that differ from the bp rect layout, so restarts are copied cell by cell from the batch that owns each cell.
- **`merge_batches.py --no-restore` instead of `bp batch merge`:** `bp batch merge` counts `batch_layout.json` as a batch and concatenates along y, which fails on rect splits. The rect split is already full grid (123 x 720), so no restore is needed.
- **Own plotter instead of `bp batch plot`:** `bp batch plot` only handles (time, y, x) variables (GPP, NPP, VEGC, SOC, TLAYER... are (time, pft|layer, y, x)), its default list includes RG which these runs do not write, and it loads whole files (~14 GB), so it gets killed on the 15 GB login node. `plot_merged.py` reads whole compression chunks (120 time steps) at a time.
- **Slurm exit status alone is not enough:** dvmdostem logs per-cell exceptions to `output/fail_log.txt` and the job still exits 0, so the monitor checks `run_status.nc`.

## Run status codes

100 success, 0 masked or not run, -5 timeout, -100 failure, -9999 fill.

## Setting up from scratch

This section rebuilds the exact environment used for the Nov 2026 runs: Woodwell GCP Slurm cluster, login node
`cluster1-slurm-login-001`, user `ejafarov_woodwellclimate_org`. Everything the GitHub branches don't contain is saved in
`~/wiemip_setup/`. Back that folder up (e.g. `gsutil -m cp -r ~/wiemip_setup gs://wiemip/...`) because it is the only copy
of the local changes.

```
~/wiemip_setup/
  repo_versions.txt                 remote, branch and HEAD of each repo at the time of the runs
  bpconfig.example                  copy of ~/.bpconfig
  patches/batch-processing/         0001-*.patch (local commit) + uncommitted.patch
  patches/Circumpolar_TEM_aux_scripts/  0001-*.patch (local commit) + uncommitted.patch
  patches/dvm-dos-tem/              uncommitted.patch (Makefile, config, output_spec, parameters, ...)
  scripts/                          run_1pctco2_case.py, prepare_split_run.py, remap_split_restarts.py,
                                    merge_batches.py, plot_merged.py, run_1pctco2_case.md
```

I checked that applying these patches to the base commits below reproduces the working trees file for file.

### 1. Repositories, branches and commits

Everything goes in `$HOME` (`bp` looks for `<basedir>/dvm-dos-tem`, with `basedir` set in `~/.bpconfig`).

| Repo (in `~`) | Remote | Branch | Base commit to check out | Local changes to apply |
|---|---|---|---|---|
| `dvm-dos-tem` | `https://github.com/uaf-arctic-eco-modeling/dvm-dos-tem.git` | `regional_wetland_opt` | `68d0fac0d3697266ed322cf22a17427ef3d3ef9e` (2026-03-11, "Improve MPI build environment setup and fix soil layer bounds") | `uncommitted.patch` |
| `batch-processing` | `git@github.com:Elchin/batch-processing.git` | `wetland_bp` | `3af7b3e3980933cb6e87254637fa06e422111128` ("Add CMT run-mask prefilters to bp batch split") | `0001-Adapt-bp-batch-split-with-wiemip-architecture-option.patch` (local commit `1eaec2b`, not on GitHub), then `uncommitted.patch` |
| `dvmdostem-wiemip` | `https://github.com/Elchin/dvmdostem-wiemip.git` | `main` | `1dfb4e1af11adfeaddb0e67103491b8f809c7ea3` (= origin/main) | none; only `setup_1pctCO2_sim_files.py` and `WIEMIP_1pctCO2_SimulationInputFiles.csv` are used |
| `Circumpolar_TEM_aux_scripts` | `git@github.com:whrc/Circumpolar_TEM_aux_scripts.git` | `wetlands` | tip of `origin/wetlands` (any commit with `1pctco2/`) | none: the commit that adds `1pctco2/` contains the workflow scripts (the patches in `~/wiemip_setup` predate it). The workflow uses `1pctco2/merge_batches.py`, not the repo-root `merge_batches.py`. |

Notes:
- `batch-processing`: local `wetland_bp` is ahead 1 / behind 1 of GitHub. GitHub's newer commit `7fa7c15` adds the same files in a different form, so the local commit does **not** apply on top of `origin/wetland_bp`. Use the base commit above.
- `batch-processing` uncommitted changes, both required:
  - The `batch_dir` template value used by `slurm_runner_localscratch.sh`.
  - Climate and fire files are split with `ncks` (fast, parallel) instead of xarray.
- `dvm-dos-tem` uncommitted changes:
  - `Makefile` points at the parallel netCDF/HDF5 build, which the MPI binary needs.
  - `include/ModelData.h` adds `#include <netcdf.h>` in the MPI branch.
  - `config/config.js` and `config/output_spec.csv` hold the WIEMIP outputs (these are what `bp` copies into every batch).
  - `parameters/cmt_*.txt` hold the calibrated wetland parameters.
  - `scripts/util/setup_working_directory.py` adds `restart_from` to the key order (`bp` also patches this itself if it is missing).

```bash
cd ~
S=~/wiemip_setup/patches

git clone -b regional_wetland_opt https://github.com/uaf-arctic-eco-modeling/dvm-dos-tem.git
git -C dvm-dos-tem checkout -B regional_wetland_opt 68d0fac0d3697266ed322cf22a17427ef3d3ef9e
git -C dvm-dos-tem apply --whitespace=nowarn $S/dvm-dos-tem/uncommitted.patch

git clone -b wetland_bp git@github.com:Elchin/batch-processing.git
git -C batch-processing checkout -B wetland_bp 3af7b3e3980933cb6e87254637fa06e422111128
git -C batch-processing am --whitespace=nowarn $S/batch-processing/0001-*.patch
git -C batch-processing apply --whitespace=nowarn $S/batch-processing/uncommitted.patch

git clone https://github.com/Elchin/dvmdostem-wiemip.git
git -C dvmdostem-wiemip checkout 1dfb4e1af11adfeaddb0e67103491b8f809c7ea3

# workflow scripts live in 1pctco2/ of this repo (they import each other from that folder)
git clone -b wetlands git@github.com:whrc/Circumpolar_TEM_aux_scripts.git
```

### 2. System prerequisites (already present on the cluster image)

- Lmod modules from `/mnt/exacloud/lustre/modulefiles`:
  - `openmpi/v4.1.x`, installed in `/opt/apps/ompi/v4.1.x`.
  - `dvmdostem-deps/2026-02`, which loads boost 1.80.0, hdf5 1.10.9 and netcdf-c 4.4.1.1.
- Parallel netCDF/HDF5 used by the binary:
  - `/mnt/exacloud/cchang_woodwellclimate_org/software/netcdf-c/4.9.2`
  - `/mnt/exacloud/cchang_woodwellclimate_org/software/hdf5/1.10.9`
  - Boost comes from `/mnt/exacloud/lustre/software/boost/1.80.0`.
  - If the cchang tree ever disappears, edit `SW` / `NETCDF_PREFIX` in the Makefile to point at another MPI-enabled netCDF build.
- System packages: `g++`, `mpic++`, `ncks` (`nco` 5.2.1, needed by `bp batch split`), `libjsoncpp`, `liblapacke`, `libreadline`.
- `gsutil` 5.38 authenticated as the VM service account (`gcloud config list account`). It needs read and write access to `gs://wiemip`.
- Python 3.12 (`/usr/bin/python3`) with user-installed packages: `pip install --user netCDF4 numpy matplotlib xarray`. The versions used were netCDF4 1.7.4, numpy 2.4.2, matplotlib 3.10.8 and xarray 2026.2.0.
- `pipx` 1.4.3.

### 3. Compile dvmdostem (MPI build)

```bash
cd ~/dvm-dos-tem
source /etc/profile.d/z00_lmod.sh
module purge
module use /mnt/exacloud/lustre/modulefiles
module load openmpi/v4.1.x dvmdostem-deps/2026-02
mkdir -p obj
make clean
make USEMPI=true -j 8          # produces ~/dvm-dos-tem/dvmdostem
```

How the build works:
- The Makefile's `MODULE_SETUP_CMD` loads the same modules to query `mpic++ -showme:compile/link`. `USEMPI=true` adds `-DWITHMPI` and links `libmpi`, which the `mpirun -n 15` runner needs.
- The binary embeds a RUNPATH to the boost/hdf5/netcdf-4.9.2 libraries plus `/opt/apps/ompi/v4.1.x/lib`. The slurm runner prepends that RUNPATH to `LD_LIBRARY_PATH` so the MPI-parallel netCDF wins over the module's serial 4.4.1.1. Without that you get "Parallel operation on file opened for non-parallel access".

Check the build:

```bash
readelf -d dvmdostem | grep -E "RUNPATH|libmpi|libnetcdf"   # expect libmpi.so.40, libnetcdf.so.19, the 4.9.2 path
./dvmdostem --help | head
```

### 4. Install bp (batch-processing) and point it at dvm-dos-tem

```bash
pipx install -e ~/batch-processing     # editable: source edits take effect immediately; installs ~/.local/bin/bp
echo '{"basedir": "'$HOME'"}' > ~/.bpconfig   # bp uses <basedir>/dvm-dos-tem (default /opt/apps)
bp batch split --help                  # sanity check
```

`bp` resolves `-b`/`-i` relative paths against `/mnt/exacloud/$USER`. Absolute paths work as is. It takes `config.js`, `output_spec.csv` and `parameters/` from `~/dvm-dos-tem`, which is why the dvm-dos-tem patch matters for every new split.

### 5. Inputs and restarts

- Case inputs come from the CSV row in `dvmdostem-wiemip/WIEMIP_1pctCO2_SimulationInputFiles.csv`. The `setup` step copies them from `gs://wiemip/teminputs/...` into `/mnt/exacloud/$USER/<case>`.
- Restarts for the 1pctCO2 cases come from the matching ctrl split, for example `gs://wiemip/SimulationOuput/RawOutput/ctrl/Special_ctrl_WetlandOn_split` for the `*_WetlandOn` cases. The NitrogenOn cases use `Special_ctrl_WetlandOn_NitrogenOn_split`.

### 6. Smoke test, then run cases

```bash
python3 ~/Circumpolar_TEM_aux_scripts/1pctco2/run_1pctco2_case.py Special_bgc_WetlandOn \
  --output-path /mnt/exacloud/$USER/Special_bgc_WetlandOn_test \
  --restart-src gs://wiemip/SimulationOuput/RawOutput/ctrl/Special_ctrl_WetlandOn_split \
  --nfeed false --dvm-args "--restart-run -p 0 -e 0 -s 0 -t 150 -n 0" --dry-run
# inspect batch_0/slurm_runner.sh, batch_0/config/config.js, batch_0/input/ch4.nc, then:
python3 ~/Circumpolar_TEM_aux_scripts/1pctco2/run_1pctco2_case.py Special_bgc_WetlandOn --output-path /mnt/exacloud/$USER/Special_bgc_WetlandOn_test \
  --nfeed false --dvm-args "--restart-run -p 0 -e 0 -s 0 -t 150 -n 0" --only-batches 0
```

Batch 0 should finish in about 20 minutes with 23 of 23 cells at status 100. Then launch the real cases, each in its own `nohup` or `tmux`, as in the Quick start. Several cases can run side by side: each batch uses one 15-core node, and a full case of 51 batches took about one hour of queue and run time.
