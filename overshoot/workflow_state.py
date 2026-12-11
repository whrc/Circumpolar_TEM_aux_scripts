"""Resumable workflow state under <simulation>_split/workflow_state.json."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

STEPS = ("env", "inputs", "split", "verify_layout", "seed_restarts", "sync_config", "patch_slurm", "test_batch", "run", "merge", "plot")


def state_path(split_dir: Path) -> Path:
    return split_dir / "workflow_state.json"


def log_path(split_dir: Path) -> Path:
    return split_dir / "logs" / "workflow.log"


def load(split_dir: Path) -> dict[str, Any]:
    p = state_path(split_dir)
    if not p.is_file():
        return {"steps": {}, "simulation": None}
    with p.open() as fh:
        return json.load(fh)


def save(split_dir: Path, data: dict[str, Any]) -> None:
    split_dir.mkdir(parents=True, exist_ok=True)
    (split_dir / "logs").mkdir(exist_ok=True)
    with state_path(split_dir).open("w") as fh:
        json.dump(data, fh, indent=2)
        fh.write("\n")


def step_done(data: dict[str, Any], step: str) -> bool:
    return data.get("steps", {}).get(step, {}).get("status") == "done"


def mark_step(split_dir: Path, data: dict[str, Any], step: str, *, status: str = "done", detail: str = "") -> None:
    data.setdefault("steps", {})[step] = {
        "status": status,
        "at": datetime.now(timezone.utc).isoformat(),
        "detail": detail,
    }
    save(split_dir, data)
    line = f"[{step}] {status}"
    if detail:
        line += f" — {detail}"
    with log_path(split_dir).open("a") as fh:
        fh.write(line + "\n")