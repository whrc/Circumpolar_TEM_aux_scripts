#!/usr/bin/env bash
# One-line summary per wetland remerge run (local + GCS all_merged_v2).
set -euo pipefail
LOG=/mnt/exacloud/ejafarov_woodwellclimate_org/remerge/logs
ROOT=/mnt/exacloud/ejafarov_woodwellclimate_org/remerge
GCS=gs://wiemip/SimulationOuput/RawOutput

RUNS=(
  ctrl/Special_ctrl_WetlandOn_NitrogenOn_split
  ctrl/Special_ctrl_WetlandOn_split
  ukesm_cou/Special_cou_ukesm_WetlandOn_NitrogenOn_split
  ipsl_cou/Special_cou_ipsl_WetlandOn_NitrogenOn_split
  gfdl_cou/Special_cou_gfdl_WetlandOn_NitrogenOn_split
  ukesm_cou/Special_cou_ukesm_WetlandOn_split
)

echo "=== Wetland remerge status $(date -u +%Y-%m-%dT%H:%MZ) UTC ==="
for rel in "${RUNS[@]}"; do
  set +e
  base=$(basename "$rel")
  n=$(ls "$ROOT/$base/all_merged_v2"/*.nc 2>/dev/null | wc -l)
  merge_state=pending
  if grep -q 'Merge complete' "$LOG/merge_${base}.log" 2>/dev/null; then merge_state=done
  elif pgrep -f "merge_batches.py -b $ROOT/$base" >/dev/null 2>&1; then merge_state=running
  fi
  gcs_n=0
  if gcs_list=$(gsutil ls "${GCS}/${rel}/all_merged_v2/"*.nc 2>/dev/null); then
    gcs_n=$(echo "$gcs_list" | wc -l)
  fi
  soc=""
  if [[ -f "$ROOT/$base/all_merged_v2/SOC_yearly_tr.nc" ]]; then
    soc=$(ls -lh "$ROOT/$base/all_merged_v2/SOC_yearly_tr.nc" | awk '{print $5}')
  fi
  echo "${base}: local ${n}/32 merge=${merge_state} gcs=${gcs_n}/32 soc=${soc:-n/a}"
  set -e
done
set +e
pgrep -af 'merge_batches.py|gsutil.*all_merged_v2' | head -3 || true
exit 0
