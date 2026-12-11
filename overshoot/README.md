# WIEMIP overshoot workflow driver

Python package under `Circumpolar_TEM_aux_scripts/overshoot/` that drives the overshoot chain:

**`Special_spin_*` → `Special_historic_*` → scenario rows (e.g. `Special_l_*`)**

Use the **full simulation name** from `WEIMIP_Overshoot_SimulationInputs.csv` (the driver does not invent names).

## Prerequisites

| Component | Branch / notes |
|-----------|----------------|
| `~/dvm-dos-tem` | `master` (or `--dvm-ref`) |
| `~/batch-processing` | **`wiemip`** (`bp batch wiemip_split`, not legacy `batch split`) |
| `~/dvmdostem-wiemip` | `setup_overshoot_sim_files.py` + CSV |
| `~/Circumpolar_TEM_aux_scripts` | `main` (this package) |
| `pyddt` | `pipx runpip batch-processing install -e ~/dvm-dos-tem/pyddt` |

## Critical split defaults

Production spin on GCS uses **188 batches** with **`--cells-per-batch 100`** (not 200), rect split, CMT0 filter, no max-CMT:

```text
gs://wiemip/OvershootOutput/RawOutput/Special_spin_FireOn/batch_layout.json
```

Historic and scenario splits **must match** that layout so batch-index restarts align.

## Restart chain

| Simulation | Parent | Restart file |
|------------|--------|----------------|
| `Special_spin_FireOn` | — | — |
| `Special_historic_FireOn` | `Special_spin_FireOn` | `restart-sp.nc` |
| `Special_l_FireOn` | `Special_historic_FireOn` | `restart-tr.nc` |

GCS parents live under:

```text
gs://wiemip/OvershootOutput/RawOutput/<parent_simulation>/
```

Local parent override: `--parent-split /mnt/exacloud/$USER/Special_historic_FireOn_split`

## Stage years (from name prefix)

| Prefix | `-p -e -s -t -n` |
|--------|------------------|
| `Special_spin_*` | `100 2000 200 0 0` |
| `Special_historic_*` | `0 0 0 174 0` |
| Other `Special_*` (e.g. `Special_l_*`) | `0 0 0 0 277` |

## Main CLI

```bash
python3 ~/Circumpolar_TEM_aux_scripts/overshoot/run_overshoot_case.py \
  --simulation Special_historic_FireOn \
  --phase all \
  --dest-folder /mnt/exacloud/$USER \
  --slurm-partition compute \
  --mpi-ranks 15 \
  --localscratch \
  --skip-env   # if env already built
```

Phases:

- **`setup`**: optional env, `setup_overshoot_sim_files.py`, `bp batch wiemip_split`, layout verify, seed restarts, `output_spec.csv` sync, Slurm patch
- **`run`**: `sbatch` batch_0, then `bp batch run --skip-complete`, optional `check_runs.py`
- **`merge`**: `merge_batches.py` → `all_merged_restored` (default pattern `*_tr.nc` for historic) and `plot_nc_all_files.py`
- **`all`**: setup + run + merge

State and log: `<dest>/<simulation>_split/workflow_state.json` and `logs/workflow.log`. Re-run the same command to skip completed steps; use `--force` to redo.

## Full three-case example (FireOn)

### 1. Spin (no restarts)

```bash
python3 ~/Circumpolar_TEM_aux_scripts/overshoot/run_overshoot_case.py \
  --simulation Special_spin_FireOn \
  --phase all \
  --dest-folder /mnt/exacloud/$USER \
  --slurm-partition compute \
  --mpi-ranks 15 \
  --localscratch \
  --skip-env
```

Upload target (optional, manual today):  
`gs://wiemip/OvershootOutput/RawOutput/Special_spin_FireOn/`

### 2. Historic (restarts from spin GCS)

```bash
python3 ~/Circumpolar_TEM_aux_scripts/overshoot/run_overshoot_case.py \
  --simulation Special_historic_FireOn \
  --phase all \
  --dest-folder /mnt/exacloud/$USER \
  --slurm-partition compute \
  --mpi-ranks 15 \
  --localscratch \
  --skip-env
```

Restarts default:  
`gs://wiemip/OvershootOutput/RawOutput/Special_spin_FireOn/batch_N/output/restart-sp.nc`

Or after local spin completes:

```bash
  --parent-split /mnt/exacloud/$USER/Special_spin_FireOn_split
```

### 3. Low-overshoot scenario (`Special_l_FireOn`)

```bash
python3 ~/Circumpolar_TEM_aux_scripts/overshoot/run_overshoot_case.py \
  --simulation Special_l_FireOn \
  --phase all \
  --dest-folder /mnt/exacloud/$USER \
  --slurm-partition compute \
  --mpi-ranks 15 \
  --localscratch \
  --skip-env \
  --parent-split /mnt/exacloud/$USER/Special_historic_FireOn_split
```

GCS parent alternative:  
`gs://wiemip/OvershootOutput/RawOutput/Special_historic_FireOn/`

Merge uses `*_sc.nc` (277 scenario years).

## Slurm / MPI notes

The driver patches each `batch_*/slurm_runner.sh` to set:

- `#SBATCH -p <partition>`
- `#SBATCH --cpus-per-task` = `--mpi-ranks`
- `mpirun -n <mpi-ranks>`
- For restart runs: copy `restart*.nc` to local scratch, `--restart-run`, `--no-output-cleanup`

Test a single batch before full submit:

```bash
python3 .../run_overshoot_case.py --simulation Special_historic_FireOn --phase run \
  --test-batch-only --skip-env
```

## Failure recovery

- Monitor: `python3 ~/Circumpolar_TEM_aux_scripts/check_runs.py /mnt/exacloud/$USER/Special_historic_FireOn_split`
- Prefer WIEMIP reruns: `bp batch wiemip_re-run` / `wiemip_rerun_merge` (batch-processing `wiemip` branch)

## Module reference

| File | Role |
|------|------|
| `run_overshoot_case.py` | Main entry |
| `cases.py` | Prefix → stage years, restart rules, merge patterns |
| `env_setup.py` | Repos, pyddt, optional `make USEMPI=true` |
| `seed_restarts.py` | GCS or local parent → `batch_N/output/` + `config.js` |
| `patch_slurm.py` | cpus-per-task, restart-run, localscratch restart copy |
| `sync_batch_config.py` | `output_spec.csv` → all batches |
| `verify_layout.py` | `batch_layout.json` vs GCS/file reference |
| `workflow_state.py` | Resumable step tracking |

## Legacy helper

`~/Circumpolar_TEM_aux_scripts/seed_spin_restarts_gcs.py` remains valid for historic-only GCS spin seeding; prefer `overshoot/seed_restarts.py` for `restart-tr` and local parents.