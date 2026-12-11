#!/usr/bin/env bash
# Re-merge legacy wetland splits (batch_info.json / no batch_layout.json)
# into all_merged_v2/ using merge_batches.py placement by per-batch offsets.
#
# Usage:
#   ./remerge_wetland_runs.sh                 # all listed runs
#   ./remerge_wetland_runs.sh ctrl/..._split   # one relative path under RawOutput
#   SYNC_ONLY=1 ./remerge_wetland_runs.sh ...  # sync data only
#   MERGE_ONLY=1 ./remerge_wetland_runs.sh ... # merge already-synced local dirs
set -euo pipefail

GCS_ROOT="${GCS_ROOT:-gs://wiemip/SimulationOuput/RawOutput}"
LOCAL_ROOT="${LOCAL_ROOT:-/mnt/exacloud/ejafarov_woodwellclimate_org/remerge}"
MERGE_SCRIPT="${MERGE_SCRIPT:-/home/ejafarov_woodwellclimate_org/Circumpolar_TEM_aux_scripts/merge_batches.py}"
OUT_NAME="${OUT_NAME:-all_merged_v2}"
# Variables to merge: taken from each run's existing all_merged/*.nc (override with VARS=...)
PATTERN="${PATTERN:-*.nc}"

RUNS=(
  ctrl/Special_ctrl_WetlandOn_NitrogenOn_split
  ctrl/Special_ctrl_WetlandOn_split
  ukesm_cou/Special_cou_ukesm_WetlandOn_NitrogenOn_split
  ipsl_cou/Special_cou_ipsl_WetlandOn_NitrogenOn_split
  gfdl_cou/Special_cou_gfdl_WetlandOn_NitrogenOn_split
  ukesm_cou/Special_cou_ukesm_WetlandOn_split
)

if [[ $# -gt 0 ]]; then
  RUNS=("$@")
fi

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }

list_vars() {
  local gcs_run="$1"
  if [[ -n "${VARS:-}" ]]; then
    printf '%s\n' $VARS
    return
  fi
  gsutil ls "${gcs_run}/${OUT_NAME_SRC:-all_merged}/"*.nc 2>/dev/null \
    | xargs -n1 basename \
    || true
}

sync_run() {
  local rel="$1"
  local gcs="${GCS_ROOT}/${rel}"
  local local_dir="${LOCAL_ROOT}/$(basename "$rel")"
  mkdir -p "$local_dir"

  log "Listing variables from ${gcs}/all_merged/"
  mapfile -t var_list < <(list_vars "$gcs")
  if [[ ${#var_list[@]} -eq 0 ]]; then
    log "ERROR: no variables found in ${gcs}/all_merged/"
    return 1
  fi
  log "Will sync ${#var_list[@]} variables for $(basename "$rel")"

  mapfile -t batches < <(gsutil ls "${gcs}/" | grep -E '/batch_[0-9]+/$' || true)
  log "Found ${#batches[@]} batches"

  for b in "${batches[@]}"; do
    local name
    name=$(basename "$b")
    mkdir -p "${local_dir}/${name}/output" "${local_dir}/${name}/input"
    gsutil -q cp "${b}batch_info.json" "${local_dir}/${name}/batch_info.json"
    # run-mask kept for inspection / future masked merges
    if gsutil -q stat "${b}input/run-mask.nc" 2>/dev/null; then
      gsutil -q cp "${b}input/run-mask.nc" "${local_dir}/${name}/input/run-mask.nc"
    fi
    for v in "${var_list[@]}"; do
      if gsutil -q stat "${b}output/${v}" 2>/dev/null; then
        gsutil -q cp "${b}output/${v}" "${local_dir}/${name}/output/${v}"
      else
        log "WARN: missing ${name}/output/${v}"
      fi
    done
    log "synced ${name}"
  done
  log "Sync complete -> ${local_dir}"
}

merge_run() {
  local rel="$1"
  local local_dir="${LOCAL_ROOT}/$(basename "$rel")"
  local out_dir="${local_dir}/${OUT_NAME}"
  mkdir -p "$out_dir"
  log "Merging ${local_dir} -> ${out_dir}"
  python3 "$MERGE_SCRIPT" \
    -b "$local_dir" \
    -o "$out_dir" \
    --pattern "$PATTERN" \
    --no-restore
  log "Merge done: ${out_dir}"
}

check_soc() {
  local rel="$1"
  local soc="${LOCAL_ROOT}/$(basename "$rel")/${OUT_NAME}/SOC_yearly_tr.nc"
  if [[ ! -f "$soc" ]]; then
    log "CHECK FAIL: missing $soc"
    return 1
  fi
  python3 - "$soc" <<'PY'
import sys
from pathlib import Path
import netCDF4 as nc
import numpy as np
path = Path(sys.argv[1])
size_mb = path.stat().st_size / (1024 * 1024)
with nc.Dataset(path) as ds:
    name = [v for v in ds.variables if v not in ds.dimensions][0]
    var = ds.variables[name]
    fill = getattr(var, "_FillValue", -9999.0)
    # count cells with any finite non-fill value over time (and extra dims)
    data = var[:]
    if np.ma.isMaskedArray(data):
        valid = ~data.mask
    else:
        valid = np.isfinite(data) & (data != fill)
    # collapse to spatial (y, x)
    while valid.ndim > 2:
        valid = valid.any(axis=0)
    n_valid = int(valid.sum())
print(f"SOC size: {size_mb:.1f} MB")
print(f"SOC valid cells: {n_valid}")
ok_size = 25.0 <= size_mb <= 40.0
ok_cells = 1100 <= n_valid <= 1400
print(f"CHECK {'PASS' if ok_size and ok_cells else 'FAIL'} (expect ~32 MB, ~1270 cells)")
sys.exit(0 if ok_size and ok_cells else 2)
PY
}

upload_run() {
  local rel="$1"
  local local_dir="${LOCAL_ROOT}/$(basename "$rel")/${OUT_NAME}"
  local gcs="${GCS_ROOT}/${rel}/${OUT_NAME}"
  log "Uploading ${local_dir} -> ${gcs}/"
  gsutil -m rsync -r "$local_dir" "$gcs"
}

for rel in "${RUNS[@]}"; do
  log "==== ${rel} ===="
  if [[ "${MERGE_ONLY:-0}" != "1" ]]; then
    sync_run "$rel"
  fi
  if [[ "${SYNC_ONLY:-0}" != "1" ]]; then
    merge_run "$rel"
    check_soc "$rel" || true
    if [[ "${UPLOAD:-0}" == "1" ]]; then
      upload_run "$rel"
    fi
  fi
done

log "All done. Output folder name: ${OUT_NAME}"
log "Local root: ${LOCAL_ROOT}"
