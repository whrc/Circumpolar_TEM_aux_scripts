"""Optional environment: repos, pyddt, modules, dvm-dos-tem build."""

from __future__ import annotations

import os
import shlex
import subprocess
from pathlib import Path
from typing import Callable


LogFn = Callable[[str], None]


def _run(cmd: list[str], *, dry_run: bool, log: LogFn) -> None:
    line = " ".join(shlex.quote(c) for c in cmd)
    log(f"$ {line}")
    if dry_run:
        return
    subprocess.run(cmd, check=True)


def exacloud_user_dir() -> Path:
    user = os.environ.get("USER", "ejafarov_woodwellclimate_org")
    return Path("/mnt/exacloud") / user


def run_env_setup(
    *,
    home: Path,
    dry_run: bool,
    log: LogFn,
    dvm_repo: str | None,
    dvm_ref: str,
    aux_ref: str,
    bp_ref: str,
    skip_build: bool,
    pipx_env: str = "batch-processing",
) -> None:
    """Clone/checkout repos and build dvmdostem with MPI."""
    dvm_dir = home / "dvm-dos-tem"
    aux_dir = home / "Circumpolar_TEM_aux_scripts"
    bp_dir = home / "batch-processing"

    if dvm_repo:
        if not dvm_dir.is_dir():
            _run(["git", "clone", dvm_repo, str(dvm_dir)], dry_run=dry_run, log=log)
        _run(["git", "-C", str(dvm_dir), "fetch", "--all"], dry_run=dry_run, log=log)
        _run(["git", "-C", str(dvm_dir), "checkout", dvm_ref], dry_run=dry_run, log=log)

    if aux_dir.is_dir():
        _run(["git", "-C", str(aux_dir), "fetch", "--all"], dry_run=dry_run, log=log)
        _run(["git", "-C", str(aux_dir), "checkout", aux_ref], dry_run=dry_run, log=log)

    if bp_dir.is_dir():
        _run(["git", "-C", str(bp_dir), "fetch", "--all"], dry_run=dry_run, log=log)
        _run(["git", "-C", str(bp_dir), "checkout", bp_ref], dry_run=dry_run, log=log)

    pyddt = dvm_dir / "pyddt"
    if pyddt.is_dir():
        _run(
            ["pipx", "runpip", pipx_env, "install", "-e", str(pyddt)],
            dry_run=dry_run,
            log=log,
        )

    if skip_build:
        log("skip_build=True — not running make USEMPI=true")
        return

    build_cmds = (
        "source /etc/profile.d/z00_lmod.sh && "
        "module purge && "
        "module use /mnt/exacloud/lustre/modulefiles && "
        "module load openmpi && "
        "module load dvmdostem-deps && "
        f"cd {shlex.quote(str(dvm_dir))} && make USEMPI=true"
    )
    log(f"$ bash -lc {build_cmds!r}")
    if not dry_run:
        subprocess.run(["bash", "-lc", build_cmds], check=True, cwd=dvm_dir)