"""Compare batch_layout.json to a reference (file or GCS via gsutil)."""

from __future__ import annotations

import json
import subprocess
import tempfile
from pathlib import Path
from typing import Any


def load_layout(path: Path) -> dict[str, Any]:
    with path.open() as fh:
        return json.load(fh)


def fetch_gcs_layout(gcs_path: str) -> Path:
    tmp = tempfile.NamedTemporaryFile(suffix="_batch_layout.json", delete=False)
    tmp.close()
    dest = Path(tmp.name)
    subprocess.run(["gsutil", "-q", "cp", gcs_path, str(dest)], check=True)
    return dest


def layouts_match(a: dict[str, Any], b: dict[str, Any]) -> tuple[bool, str]:
    if a.get("blocks") != b.get("blocks"):
        na = len(a.get("blocks", []))
        nb = len(b.get("blocks", []))
        return False, f"blocks differ (len {na} vs {nb})"
    for key in ("Y", "X"):
        if a.get(key) != b.get(key):
            return False, f"{key} differs ({a.get(key)} vs {b.get(key)})"
    return True, "ok"


def verify_layout(
    split_dir: Path,
    reference: str,
    *,
    warn_only: bool = False,
) -> bool:
    local = split_dir / "batch_layout.json"
    if not local.is_file():
        msg = f"missing {local}"
        if warn_only:
            print(f"WARNING: {msg}")
            return False
        raise FileNotFoundError(msg)

    target = load_layout(local)
    ref_path: Path
    cleanup = False
    if reference.startswith("gs://"):
        ref_path = fetch_gcs_layout(reference)
        cleanup = True
    else:
        ref_path = Path(reference).expanduser().resolve()
    try:
        ref = load_layout(ref_path)
        ok, detail = layouts_match(target, ref)
        print(f"batch_layout.json vs reference: {detail}")
        if not ok and not warn_only:
            raise ValueError(detail)
        return ok
    finally:
        if cleanup:
            ref_path.unlink(missing_ok=True)