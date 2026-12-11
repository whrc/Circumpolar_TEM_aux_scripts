#!/usr/bin/env bash
#
# For coupled (COU) wetland splits: sync failing batches from GCS, run
# resubmit_failed_cells.py (Slurm retries for non-100 run_status cells),
# merge updated batch outputs into the full local remerge tree, write
# all_merged_v3, rsync fixed batches + merged folder back to GCS.
#
# Run in background: nohup bash cou_retry_merge_v3_driver.sh >> ~/cou_v3.log 2>&1 &
#
set -euo pipefail

LOGDIR="${LOGDIR:-/mnt/exacloud/ejafarov_woodwellclimate_org/remerge/logs}"
MERGE_SCRIPT="${MERGE_SCRIPT:-/home/ejafarov_woodwellclimate_org/Circumpolar_TEM_aux_scripts/merge_batches.py}"
RESUBMIT_PY="${RESUBMIT_PY:-/home/ejafarov_woodwellclimate_org/Circumpolar_TEM_aux_scripts/resubmit_failed_cells.py}"
GCS_ROOT="${GCS_ROOT:-gs://wiemip/SimulationOuput/RawOutput}"
MERGE_DIR_NAME="${MERGE_DIR_NAME:-all_merged_v3}"
# Batches with incomplete run_status vs ctrl Nitrogen-On reference
BATCHES=(31 38 39)

# (gcs_rel_path, local_merge_name)
RUNS=(
  "ukesm_cou/Special_cou_ukesm_WetlandOn_NitrogenOn_split|Special_cou_ukesm_WetlandOn_NitrogenOn_split"
  "ipsl_cou/Special_cou_ipsl_WetlandOn_NitrogenOn_split|Special_cou_ipsl_WetlandOn_NitrogenOn_split"
  "gfdl_cou/Special_cou_gfdl_WetlandOn_NitrogenOn_split|Special_cou_gfdl_WetlandOn_NitrogenOn_split"
)

WORK_TOP="${WORK_TOP:-/mnt/exacloud/ejafarov_woodwellclimate_org/cou_retry_work}"
MERGE_BASE="${MERGE_BASE:-/mnt/exacloud/ejafarov_woodwellclimate_org/remerge}"

mkdir -p "$LOGDIR"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
MAINLOG="${LOGDIR}/cou_v3_driver_${TS}.log"
exec > >(tee -a "$MAINLOG") 2>&1

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%SZ)" "$*"; }

for entry in "${RUNS[@]}"; do
  GCS_REL="${entry%%|*}"
  LOCAL_NAME="${entry##*|}"
  GCS_SPLIT="${GCS_ROOT}/${GCS_REL}"
  FULL_MERGE="${MERGE_BASE}/${LOCAL_NAME}"
  WORK_SPLIT="${WORK_TOP}/${LOCAL_NAME}"

  log "======== ${LOCAL_NAME} ========"
  if [[ ! -d "$FULL_MERGE" ]]; then
    log "SKIP: missing merge tree ${FULL_MERGE}"
    continue
  fi

  mkdir -p "$WORK_SPLIT"
  # Work split only needs the batches we retry (full dirs from GCS for sbatch + config)
  for b in "${BATCHES[@]}"; do
    log "gsutil rsync ${GCS_SPLIT}/batch_${b} -> ${WORK_SPLIT}/batch_${b}"
    mkdir -p "${WORK_SPLIT}/batch_${b}"
    gsutil -m rsync -r "${GCS_SPLIT}/batch_${b}" "${WORK_SPLIT}/batch_${b}"
  done

  log "resubmit_failed_cells (--only-batches ${BATCHES[*]}) ..."
  python3 "$RESUBMIT_PY" "$WORK_SPLIT" --only-batches "${BATCHES[@]}" --force-submit

  # Copy fixed batch outputs into full merge tree
  for b in "${BATCHES[@]}"; do
    if [[ ! -d "${WORK_SPLIT}/batch_${b}/output" ]]; then
      log "WARN: batch_${b}/output missing after retry"
      continue
    fi
    log "rsync batch_${b} output -> full merge tree"
    rsync -a "${WORK_SPLIT}/batch_${b}/output/" "${FULL_MERGE}/batch_${b}/output/"
    # run-mask may have been rewritten in retry flow — prefer GCS-consistency: copy from work if present
    if [[ -f "${WORK_SPLIT}/batch_${b}/input/run-mask.nc" ]]; then
      cp -f "${WORK_SPLIT}/batch_${b}/input/run-mask.nc" "${FULL_MERGE}/batch_${b}/input/run-mask.nc"
    fi
  done

  OUT_MERGE="${FULL_MERGE}/${MERGE_DIR_NAME}"
  mkdir -p "$OUT_MERGE"
  log "merge_batches -> ${OUT_MERGE}"
  python3 "$MERGE_SCRIPT" \
    -b "$FULL_MERGE" \
    -o "$OUT_MERGE" \
    --pattern "*.nc" \
    --no-restore \
    --skip-existing

  log "gsutil rsync batches ${BATCHES[*]} + ${MERGE_DIR_NAME} -> ${GCS_SPLIT}"
  for b in "${BATCHES[@]}"; do
    gsutil -m rsync -r "${FULL_MERGE}/batch_${b}" "${GCS_SPLIT}/batch_${b}"
  done
  gsutil -m rsync -r "$OUT_MERGE" "${GCS_SPLIT}/${MERGE_DIR_NAME}"

  SOC="${OUT_MERGE}/SOC_yearly_tr.nc"
  if [[ -f "$SOC" ]]; then
    python3 - "$SOC" <<'PY'
import sys
from pathlib import Path
import netCDF4 as nc
import numpy as np
p = Path(sys.argv[1])
with nc.Dataset(p) as ds:
    name = [v for v in ds.variables if v not in ds.dimensions][0]
    v = ds.variables[name]
    fill = getattr(v, "_FillValue", -9999.0)
    sl = v[-1, 0, :, :] if v.ndim == 4 else v[-1, :, :]
    if np.ma.isMaskedArray(sl):
        valid = ~sl.mask
    else:
        valid = np.isfinite(sl) & (sl != fill)
    print(f"SOC {p.stat().st_size/1024/1024:.1f} MB valid_cells≈{int(valid.sum())}")
PY
  fi
done

log "COU_RETRY_MERGE_V3_DONE"
