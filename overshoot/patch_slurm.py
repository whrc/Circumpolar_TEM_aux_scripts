"""Patch batch slurm_runner.sh for partition, MPI ranks, cpus-per-task, restart runs."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Sequence

RESTART_COPY_LINE = 'cp -f "$NFS_OUT"/restart*.nc "$LOCAL_OUT"/ 2>/dev/null || true'


def mpirun_rank_flags(mpi_ranks: int | None) -> str:
    if mpi_ranks is None:
        return "--use-hwthread-cpus"
    return f"-n {mpi_ranks}"


def patch_one_slurm(
    slurm_path: Path,
    *,
    partition: str | None,
    mpi_ranks: int | None,
    stage_years: str,
    restart_run: bool,
    dry_run: bool,
) -> bool:
    if not slurm_path.is_file():
        return False
    text = slurm_path.read_text(encoding="utf-8")
    original = text

    if partition:
        if re.search(r"#SBATCH\s+-p\s+", text):
            text = re.sub(r"#SBATCH\s+-p\s+\S+", f"#SBATCH -p {partition}", text, count=1)
        elif re.search(r"#SBATCH\s+--partition=", text):
            text = re.sub(r"#SBATCH\s+--partition=\S+", f"#SBATCH --partition={partition}", text, count=1)

    cpus = mpi_ranks if mpi_ranks is not None else None
    if cpus is not None:
        if re.search(r"#SBATCH\s+--cpus-per-task=", text):
            text = re.sub(r"#SBATCH\s+--cpus-per-task=\d+", f"#SBATCH --cpus-per-task={cpus}", text, count=1)
        else:
            insert_after = re.search(r"#SBATCH\s+-N\s+\d+", text)
            line = f"\n#SBATCH --cpus-per-task={cpus}\n"
            if insert_after:
                pos = insert_after.end()
                text = text[:pos] + line + text[pos:]
            else:
                text = line + text

    rank_flags = mpirun_rank_flags(mpi_ranks)
    if mpi_ranks is not None and re.search(r'MPI_RANK_FLAGS="[^"]*"', text):
        text = re.sub(
            r'MPI_RANK_FLAGS="[^"]*"',
            f'MPI_RANK_FLAGS="-n {mpi_ranks} --use-hwthread-cpus"',
            text,
            count=1,
        )

    if re.search(r"mpirun (?:-n \d+|--use-hwthread-cpus) ", text):
        text = re.sub(r"mpirun (?:-n \d+|--use-hwthread-cpus) ", f"mpirun {rank_flags} ", text, count=1)
    else:
        text = re.sub(
            r"mpirun -x HDF5_USE_FILE_LOCKING",
            f"mpirun {rank_flags} -x HDF5_USE_FILE_LOCKING",
            text,
            count=1,
        )

    if restart_run and RESTART_COPY_LINE not in text and "\nmpirun " in text:
        text = text.replace(
            "\nmpirun ",
            "\n# Stage restart files into local scratch so dvmdostem can read them\n"
            f"{RESTART_COPY_LINE}\n\nmpirun ",
            1,
        )

    if stage_years:
        text = re.sub(
            r"-p \d+ -e \d+ -s \d+ -t \d+ -n \d+",
            stage_years.strip(),
            text,
            count=1,
        )

    if restart_run:
        mpirun_tail = text.split("mpirun ", 1)[-1] if "mpirun " in text else ""
        extra: Sequence[str] = ("--restart-run", "--no-output-cleanup")
        missing = [f for f in extra if f not in mpirun_tail]
        if missing and '-f "$LOCAL_CONFIG"' in text:
            text = text.replace(
                '-f "$LOCAL_CONFIG"',
                '-f "$LOCAL_CONFIG" ' + " ".join(missing),
                1,
            )

    if text == original:
        return False
    if not dry_run:
        slurm_path.write_text(text, encoding="utf-8")
    return True


def patch_split(
    split_dir: Path,
    *,
    partition: str,
    mpi_ranks: int,
    stage_years: str,
    restart_run: bool,
    dry_run: bool,
) -> int:
    patched = 0
    for batch in sorted(split_dir.glob("batch_*")):
        if not batch.is_dir():
            continue
        if patch_one_slurm(
            batch / "slurm_runner.sh",
            partition=partition,
            mpi_ranks=mpi_ranks,
            stage_years=stage_years,
            restart_run=restart_run,
            dry_run=dry_run,
        ):
            patched += 1
    return patched