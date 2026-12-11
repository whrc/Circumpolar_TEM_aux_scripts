"""Overshoot simulation naming, stage years, and restart-chain rules."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Optional


class CaseKind(str, Enum):
    SPIN = "spin"
    HISTORIC = "historic"
    SCENARIO = "scenario"
    CTRL = "ctrl"
    OTHER = "other"


@dataclass(frozen=True)
class StageYears:
    p: int = 0
    e: int = 0
    s: int = 0
    t: int = 0
    n: int = 0

    def as_cli_args(self) -> list[str]:
        return [
            "--p", str(self.p),
            "--e", str(self.e),
            "--s", str(self.s),
            "--t", str(self.t),
            "--n", str(self.n),
        ]


@dataclass(frozen=True)
class RestartSpec:
    """Parent split simulation name (for local/GCS paths) and restart filename."""

    parent_simulation: Optional[str]
    restart_file: Optional[str]
    gcs_parent_root: Optional[str] = None

    @property
    def needed(self) -> bool:
        return self.parent_simulation is not None and self.restart_file is not None


DEFAULT_GCS_OVERSHOOT_RAW = "gs://wiemip/OvershootOutput/RawOutput"

# Production spin layout on GCS (188 batches with cells-per-batch=100).
DEFAULT_SPIN_LAYOUT_REFERENCE = (
    f"{DEFAULT_GCS_OVERSHOOT_RAW}/Special_spin_FireOn/batch_layout.json"
)

DEFAULT_SPLIT = {
    "split_mode": "rect",
    "cells_per_batch": 100,
    "min_cells_per_batch": 16,
    "cmt0_filter": True,
    "no_max_cmt": True,
}


def kind_for_simulation(simulation: str) -> CaseKind:
    if simulation.startswith("Special_spin_"):
        return CaseKind.SPIN
    if simulation.startswith("Special_historic_"):
        return CaseKind.HISTORIC
    if simulation.startswith("Special_ctrl_"):
        return CaseKind.CTRL
    if simulation.startswith("Special_"):
        return CaseKind.SCENARIO
    return CaseKind.OTHER


def suffix_landcover(simulation: str) -> str:
    """Last underscore segment, e.g. FireOn or Wetland."""
    return simulation.rsplit("_", 1)[-1]


def stage_years_for_simulation(simulation: str) -> StageYears:
    kind = kind_for_simulation(simulation)
    if kind == CaseKind.SPIN:
        return StageYears(p=100, e=2000, s=200, t=0, n=0)
    if kind == CaseKind.HISTORIC:
        return StageYears(p=0, e=0, s=0, t=174, n=0)
    if kind in (CaseKind.SCENARIO, CaseKind.CTRL, CaseKind.OTHER):
        return StageYears(p=0, e=0, s=0, t=0, n=277)
    return StageYears()


def restart_spec_for_simulation(
    simulation: str,
    *,
    gcs_raw_root: str = DEFAULT_GCS_OVERSHOOT_RAW,
) -> RestartSpec:
    kind = kind_for_simulation(simulation)
    if kind == CaseKind.SPIN:
        return RestartSpec(None, None)

    suffix = suffix_landcover(simulation)

    if kind == CaseKind.HISTORIC:
        parent = f"Special_spin_{suffix}"
        return RestartSpec(
            parent_simulation=parent,
            restart_file="restart-sp.nc",
            gcs_parent_root=f"{gcs_raw_root.rstrip('/')}/{parent}",
        )

    if kind in (CaseKind.SCENARIO, CaseKind.CTRL, CaseKind.OTHER):
        parent = f"Special_historic_{suffix}"
        return RestartSpec(
            parent_simulation=parent,
            restart_file="restart-tr.nc",
            gcs_parent_root=f"{gcs_raw_root.rstrip('/')}/{parent}",
        )

    return RestartSpec(None, None)


def split_dir_name(simulation: str) -> str:
    return f"{simulation}_split"


def merge_output_pattern(simulation: str) -> str:
    years = stage_years_for_simulation(simulation)
    if years.n > 0:
        return "*_sc.nc"
    if years.t > 0:
        return "*_tr.nc"
    if years.s > 0 or years.e > 0 or years.p > 0:
        return "*_sp.nc"
    return "*.nc"


def layout_reference_for_verification(simulation: str) -> Optional[str]:
    """GCS batch_layout.json used to verify batch-index alignment."""
    kind = kind_for_simulation(simulation)
    if kind == CaseKind.SPIN:
        return f"{DEFAULT_GCS_OVERSHOOT_RAW}/{simulation}/batch_layout.json"
    suffix = suffix_landcover(simulation)
    spin_name = f"Special_spin_{suffix}"
    return f"{DEFAULT_GCS_OVERSHOOT_RAW}/{spin_name}/batch_layout.json"