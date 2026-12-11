#!/usr/bin/env bash
# Wait for syncs, merge each run into all_merged_v2, optionally upload.
set -euo pipefail
LOCAL_ROOT=/mnt/exacloud/ejafarov_woodwellclimate_org/remerge
MERGE_SCRIPT=/home/ejafarov_woodwellclimate_org/Circumpolar_TEM_aux_scripts/merge_batches.py
GCS_ROOT=gs://wiemip/SimulationOuput/RawOutput
OUT_NAME=all_merged_v2
LOGDIR="${LOCAL_ROOT}/logs"
mkdir -p "$LOGDIR"

RUNS=(
  ctrl/Special_ctrl_WetlandOn_NitrogenOn_split
  ctrl/Special_ctrl_WetlandOn_split
  ukesm_cou/Special_cou_ukesm_WetlandOn_NitrogenOn_split
  ipsl_cou/Special_cou_ipsl_WetlandOn_NitrogenOn_split
  gfdl_cou/Special_cou_gfdl_WetlandOn_NitrogenOn_split
  ukesm_cou/Special_cou_ukesm_WetlandOn_split
)

check_soc() {
  local soc="$1"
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
    sl = var[-1, 0, :, :] if var.ndim == 4 else var[-1, :, :]
    if np.ma.isMaskedArray(sl):
        valid = ~sl.mask
    else:
        valid = np.isfinite(sl) & (sl != fill)
    n = int(valid.sum())
print(f"  SOC {size_mb:.1f} MB, valid_cells={n}")
sys.exit(0 if 1100 <= n <= 1400 else 2)
PY
}

for rel in "${RUNS[@]}"; do
  base=$(basename "$rel")
  local_dir="${LOCAL_ROOT}/${base}"
  out_dir="${local_dir}/${OUT_NAME}"
  sync_log="${LOGDIR}/sync_${base}.log"
  merge_log="${LOGDIR}/merge_${base}.log"

  echo "[$(date -u +%H:%M:%S)] Waiting for sync of ${base}..."
  # First run may have no sync log (synced separately); require batches present
  while true; do
    if [[ -f "$sync_log" ]] && grep -q "SYNC_DONE" "$sync_log" 2>/dev/null; then
      break
    fi
    # Special case: NitrogenOn ctrl already synced before this driver
    if [[ "$base" == "Special_ctrl_WetlandOn_NitrogenOn_split" ]] \
       && [[ -d "$local_dir/batch_0/output" ]] \
       && [[ $(ls "$local_dir"/batch_*/output/*.nc 2>/dev/null | wc -l) -gt 1000 ]]; then
      break
    fi
    sleep 30
  done

  echo "[$(date -u +%H:%M:%S)] Merging ${base} -> ${OUT_NAME}"
  mkdir -p "$out_dir"
  python3 "$MERGE_SCRIPT" \
    -b "$local_dir" \
    -o "$out_dir" \
    --pattern "*.nc" \
    --no-restore \
    --skip-existing \
    >"$merge_log" 2>&1
  echo "[$(date -u +%H:%M:%S)] Merge finished ${base} (see ${merge_log})"
  if [[ -f "${out_dir}/SOC_yearly_tr.nc" ]]; then
    check_soc "${out_dir}/SOC_yearly_tr.nc" || echo "  WARN: SOC check failed for ${base}"
  fi

  if [[ "${UPLOAD:-0}" == "1" ]]; then
    echo "[$(date -u +%H:%M:%S)] Uploading ${base}/${OUT_NAME}"
    gsutil -m rsync -r "$out_dir" "${GCS_ROOT}/${rel}/${OUT_NAME}" \
      >"${LOGDIR}/upload_${base}.log" 2>&1
  fi
done

echo "[$(date -u +%H:%M:%S)] ALL_REMERGES_DONE output_folder=${OUT_NAME}"
