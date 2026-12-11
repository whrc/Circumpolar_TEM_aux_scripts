#!/usr/bin/env bash
# Sync batch_info, run-mask, and all_merged/*.nc vars for one relative RawOutput path.
set -euo pipefail
REL="$1"
GCS_ROOT="${GCS_ROOT:-gs://wiemip/SimulationOuput/RawOutput}"
LOCAL_ROOT="${LOCAL_ROOT:-/mnt/exacloud/ejafarov_woodwellclimate_org/remerge}"
SRC="${GCS_ROOT}/${REL}"
DST="${LOCAL_ROOT}/$(basename "$REL")"
mkdir -p "$DST"

mapfile -t VARS < <(gsutil ls "${SRC}/all_merged/"*.nc | xargs -n1 basename)
echo "[$(date -u +%H:%M:%S)] ${REL}: ${#VARS[@]} vars -> ${DST}"

mapfile -t batches < <(gsutil ls "${SRC}/" | grep -E '/batch_[0-9]+/$')
n=0
for b in "${batches[@]}"; do
  name=$(basename "$b")
  mkdir -p "${DST}/${name}/output" "${DST}/${name}/input"
  [[ -f ${DST}/${name}/batch_info.json ]] || gsutil -q cp "${b}batch_info.json" "${DST}/${name}/batch_info.json"
  [[ -f ${DST}/${name}/input/run-mask.nc ]] || gsutil -q cp "${b}input/run-mask.nc" "${DST}/${name}/input/run-mask.nc" || true
  missing=()
  for v in "${VARS[@]}"; do
    [[ -f ${DST}/${name}/output/${v} ]] || missing+=("${b}output/${v}")
  done
  if ((${#missing[@]})); then
    gsutil -m -q cp "${missing[@]}" "${DST}/${name}/output/" || true
  fi
  n=$((n+1))
  echo "[$(date -u +%H:%M:%S)] ${name} ($n/${#batches[@]})"
done
echo "SYNC_DONE ${REL}"
