#!/usr/bin/env python3
"""
Resumable WIEMIP overshoot workflow driver (setup → run → merge).

Keyed by the full CSV simulation name (e.g. Special_historic_FireOn).
State: <dest>/<simulation>_split/workflow_state.json
"""

from __future__ import annotations

import argparse
import os
import shlex
import subprocess
import sys
from pathlib import Path

_PKG = Path(__file__).resolve().parent
_AUX = _PKG.parent
if str(_PKG) not in sys.path:
    sys.path.insert(0, str(_PKG))

from cases import (  # noqa: E402
    DEFAULT_SPLIT,
    kind_for_simulation,
    layout_reference_for_verification,
    merge_output_pattern,
    restart_spec_for_simulation,
    split_dir_name,
    stage_years_for_simulation,
    CaseKind,
)
from env_setup import exacloud_user_dir, run_env_setup  # noqa: E402
from patch_slurm import patch_split  # noqa: E402
from seed_restarts import (  # noqa: E402
    seed_from_gcs,
    seed_from_local_parent,
    warn_batch_count_mismatch,
)
from sync_batch_config import sync_output_spec  # noqa: E402
import workflow_state as ws  # noqa: E402
from verify_layout import verify_layout  # noqa: E402

HOME = Path.home()
DEFAULT_WIEMIP = HOME / "dvmdostem-wiemip"
SETUP_SCRIPT = DEFAULT_WIEMIP / "setup_overshoot_sim_files.py"
MERGE_SCRIPT = _AUX / "merge_batches.py"
PLOT_SCRIPT = _AUX / "plot_nc_all_files.py"
CHECK_RUNS = _AUX / "check_runs.py"


def log(split_dir: Path, msg: str) -> None:
    line = msg.rstrip()
    print(line, flush=True)
    split_dir.mkdir(parents=True, exist_ok=True)
    (split_dir / "logs").mkdir(exist_ok=True)
    with (split_dir / "logs" / "workflow.log").open("a") as fh:
        fh.write(line + "\n")


def run_cmd(cmd: list[str], *, dry_run: bool, split_dir: Path) -> None:
    log(split_dir, "$ " + " ".join(shlex.quote(c) for c in cmd))
    if dry_run:
        return
    subprocess.run(cmd, check=True)


def stage_years_cli_string(simulation: str) -> str:
    y = stage_years_for_simulation(simulation)
    return f"-p {y.p} -e {y.e} -s {y.s} -t {y.t} -n {y.n}"


def batches_arg_for_split(split_dir: Path) -> str:
    """`bp` batches path relative to /mnt/exacloud/$USER when possible."""
    split_dir = split_dir.resolve()
    base = exacloud_user_dir().resolve()
    try:
        rel = split_dir.relative_to(base)
        return rel.as_posix()
    except ValueError:
        return split_dir.as_posix()


def should_run_step(data: dict, step: str, force: bool) -> bool:
    if force:
        return True
    return not ws.step_done(data, step)


def phase_includes(step: str, phase: str) -> bool:
    if phase == "all":
        return True
    setup_steps = {
        "env", "inputs", "split", "verify_layout", "seed_restarts", "sync_config", "patch_slurm",
    }
    run_steps = {"test_batch", "run"}
    merge_steps = {"merge", "plot"}
    if phase == "setup":
        return step in setup_steps
    if phase == "run":
        return step in run_steps
    if phase == "merge":
        return step in merge_steps
    return False


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--simulation", required=True, help="Full CSV name, e.g. Special_historic_FireOn")
    ap.add_argument(
        "--phase",
        choices=("setup", "run", "merge", "all"),
        default="all",
    )
    ap.add_argument(
        "--dest-folder",
        type=Path,
        default=exacloud_user_dir(),
        help="Exacloud base (case dir and <simulation>_split live here)",
    )
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true", help="Re-run steps even if marked done")
    ap.add_argument("--skip-env", action="store_true", help="Skip env/repo/build step")

    ap.add_argument("--slurm-partition", default="compute")
    ap.add_argument("--mpi-ranks", type=int, default=15)
    ap.add_argument("--localscratch", action="store_true", help="Pass --localscratch to wiemip_split")
    ap.add_argument("--cells-per-batch", type=int, default=DEFAULT_SPLIT["cells_per_batch"])
    ap.add_argument("--test-batch-only", action="store_true", help="Run phase: submit batch_0 only")

    ap.add_argument("--wiemip-repo", type=Path, default=DEFAULT_WIEMIP)
    ap.add_argument("--setup-script", type=Path, default=SETUP_SCRIPT)
    ap.add_argument("--gcs-raw-root", default="gs://wiemip/OvershootOutput/RawOutput")
    ap.add_argument(
        "--parent-split",
        type=Path,
        default=None,
        help="Local parent split for restarts (overrides GCS parent)",
    )
    ap.add_argument(
        "--layout-reference",
        default=None,
        help="batch_layout.json path or gs://... (default: spin reference for suffix)",
    )

    ap.add_argument("--dvm-repo", default=None)
    ap.add_argument("--dvm-ref", default="master")
    ap.add_argument("--aux-ref", default="main")
    ap.add_argument("--bp-ref", default="wiemip")
    ap.add_argument("--skip-build", action="store_true")

    ap.add_argument("--merge-engine", choices=("merge_batches", "wiemip_merge"), default="merge_batches")
    ap.add_argument("--time-chunk", type=int, default=50)
    ap.add_argument("--skip-merge-existing", action="store_true")

    args = ap.parse_args()

    simulation = args.simulation
    case_dir = args.dest_folder.expanduser().resolve() / simulation
    split_dir = args.dest_folder.expanduser().resolve() / split_dir_name(simulation)
    data = ws.load(split_dir)
    data["simulation"] = simulation

    def maybe_mark(step: str, detail: str = "") -> None:
        ws.mark_step(split_dir, data, step, status="done", detail=detail)

    log_fn = lambda m: log(split_dir, m)

    years = stage_years_for_simulation(simulation)
    restart = restart_spec_for_simulation(simulation, gcs_raw_root=args.gcs_raw_root)
    kind = kind_for_simulation(simulation)

    # --- env ---
    if phase_includes("env", args.phase) and not args.skip_env:
        if should_run_step(data, "env", args.force):
            run_env_setup(
                home=HOME,
                dry_run=args.dry_run,
                log=log_fn,
                dvm_repo=args.dvm_repo,
                dvm_ref=args.dvm_ref,
                aux_ref=args.aux_ref,
                bp_ref=args.bp_ref,
                skip_build=args.skip_build,
            )
            maybe_mark("env")

    # --- inputs ---
    if phase_includes("inputs", args.phase):
        if should_run_step(data, "inputs", args.force):
            setup = args.setup_script.expanduser().resolve()
            if not setup.is_file():
                raise FileNotFoundError(f"setup script not found: {setup}")
            run_cmd(
                [
                    sys.executable,
                    str(setup),
                    "--simulation",
                    simulation,
                    "--dest-folder",
                    str(args.dest_folder.expanduser().resolve()),
                ],
                dry_run=args.dry_run,
                split_dir=split_dir,
            )
            maybe_mark("inputs", str(case_dir))

    # --- split ---
    if phase_includes("split", args.phase):
        if should_run_step(data, "split", args.force):
            if not case_dir.is_dir():
                raise FileNotFoundError(f"case inputs missing: {case_dir} (run inputs step first)")
            cmd = [
                "bp",
                "batch",
                "wiemip_split",
                "-i",
                str(case_dir),
                "-b",
                batches_arg_for_split(split_dir),
                "-sp",
                args.slurm_partition,
                "--split-mode",
                DEFAULT_SPLIT["split_mode"],
                "--cells-per-batch",
                str(args.cells_per_batch),
                "--min-cells-per-batch",
                str(DEFAULT_SPLIT["min_cells_per_batch"]),
                "-p",
                str(years.p),
                "-e",
                str(years.e),
                "-s",
                str(years.s),
                "-t",
                str(years.t),
                "-n",
                str(years.n),
                "--mpi-ranks",
                str(args.mpi_ranks),
            ]
            if DEFAULT_SPLIT["cmt0_filter"]:
                cmd.append("--cmt0-filter")
            if DEFAULT_SPLIT["no_max_cmt"]:
                cmd.append("--no-max-cmt")
            if args.localscratch:
                cmd.append("--localscratch")
            if kind == CaseKind.HISTORIC:
                cmd.append("--restart-run")
            if kind == CaseKind.SCENARIO:
                cmd.extend(["--restart-run", "--scenario-continuation"])
            run_cmd(cmd, dry_run=args.dry_run, split_dir=split_dir)
            maybe_mark("split", batches_arg_for_split(split_dir))

    # --- verify layout ---
    if phase_includes("verify_layout", args.phase):
        if should_run_step(data, "verify_layout", args.force):
            ref = args.layout_reference or layout_reference_for_verification(simulation)
            if ref and not args.dry_run:
                verify_layout(split_dir, ref, warn_only=False)
            elif ref:
                log(split_dir, f"[dry-run] would verify layout against {ref}")
            maybe_mark("verify_layout", ref or "")

    # --- seed restarts ---
    if phase_includes("seed_restarts", args.phase):
        if should_run_step(data, "seed_restarts", args.force):
            if restart.needed:
                warn_batch_count_mismatch(split_dir, args.parent_split, 188, log_fn)
                if args.parent_split:
                    ok, total = seed_from_local_parent(
                        split_dir,
                        args.parent_split,
                        restart_file=restart.restart_file or "",
                        dry_run=args.dry_run,
                        log=log_fn,
                    )
                else:
                    ok, total = seed_from_gcs(
                        split_dir,
                        gcs_parent_root=restart.gcs_parent_root or "",
                        restart_file=restart.restart_file or "",
                        dry_run=args.dry_run,
                        log=log_fn,
                    )
                if not args.dry_run and ok != total:
                    raise RuntimeError(f"restart seeding incomplete: {ok}/{total}")
                maybe_mark("seed_restarts", restart.parent_simulation or "")
            else:
                log(split_dir, "spin case: skip seed_restarts")
                maybe_mark("seed_restarts", "skipped")

    # --- sync config ---
    if phase_includes("sync_config", args.phase):
        if should_run_step(data, "sync_config", args.force):
            n = sync_output_spec(case_dir, split_dir, dry_run=args.dry_run)
            maybe_mark("sync_config", f"{n} batches")

    # --- patch slurm ---
    if phase_includes("patch_slurm", args.phase):
        if should_run_step(data, "patch_slurm", args.force):
            need_restart = restart.needed
            patched = patch_split(
                split_dir,
                partition=args.slurm_partition,
                mpi_ranks=args.mpi_ranks,
                stage_years=stage_years_cli_string(simulation),
                restart_run=need_restart,
                dry_run=args.dry_run,
            )
            maybe_mark("patch_slurm", f"{patched} scripts")

    # --- test batch ---
    if phase_includes("test_batch", args.phase):
        if should_run_step(data, "test_batch", args.force) or args.test_batch_only:
            slurm = split_dir / "batch_0" / "slurm_runner.sh"
            run_cmd(["sbatch", str(slurm)], dry_run=args.dry_run, split_dir=split_dir)
            maybe_mark("test_batch")
            if args.test_batch_only:
                return 0

    # --- run all batches ---
    if phase_includes("run", args.phase):
        if should_run_step(data, "run", args.force):
            run_cmd(
                ["bp", "batch", "run", "-b", batches_arg_for_split(split_dir), "--skip-complete"],
                dry_run=args.dry_run,
                split_dir=split_dir,
            )
            if CHECK_RUNS.is_file() and not args.dry_run:
                subprocess.run([sys.executable, str(CHECK_RUNS), str(split_dir)], check=False)
            maybe_mark("run")

    # --- merge ---
    if phase_includes("merge", args.phase):
        if should_run_step(data, "merge", args.force):
            out_dir = split_dir / "all_merged_restored"
            pattern = merge_output_pattern(simulation)
            if args.merge_engine == "wiemip_merge":
                run_cmd(
                    ["bp", "batch", "wiemip_merge", "-b", batches_arg_for_split(split_dir)],
                    dry_run=args.dry_run,
                    split_dir=split_dir,
                )
            else:
                cmd = [
                    sys.executable,
                    str(MERGE_SCRIPT),
                    "-b",
                    str(split_dir),
                    "-o",
                    str(out_dir),
                    "--pattern",
                    pattern,
                    "--time-chunk",
                    str(args.time_chunk),
                ]
                if args.skip_merge_existing:
                    cmd.append("--skip-existing")
                run_cmd(cmd, dry_run=args.dry_run, split_dir=split_dir)
            maybe_mark("merge", str(out_dir))

    # --- plot ---
    if phase_includes("plot", args.phase):
        if should_run_step(data, "plot", args.force):
            merged = split_dir / "all_merged_restored"
            if PLOT_SCRIPT.is_file() and merged.is_dir():
                run_cmd(
                    [sys.executable, str(PLOT_SCRIPT), str(merged), "--skip-existing"],
                    dry_run=args.dry_run,
                    split_dir=split_dir,
                )
            maybe_mark("plot")

    log(split_dir, f"Finished phase={args.phase} simulation={simulation}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())