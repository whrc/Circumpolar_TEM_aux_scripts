#!/usr/bin/env python3
"""
Restart Setup Script for Wetland Overshoot runs.

Usage:
  python restart_setup_wetland_overshoot.py /mnt/exacloud/.../Special_ctrl_Wetland_split [--spin-split /mnt/exacloud/.../Special_spin_Wetland_split]
"""

import argparse
import json
import shutil
import sys
from pathlib import Path

# Anchors for patching slurm_runner.sh
_RESTART_STAGE_COMMENT = "# Stage restart file from NFS to local scratch for --restart-run"
_MPIRUN_COMMENT = "# OpenMPI 4.1.x: use ROMIO instead of buggy OMPIO for NetCDF/HDF5 parallel I/O"

def insert_restart_flags(line: str) -> str:
    """
    Add --no-output-cleanup and --restart-run after '-l disabled' (or just anywhere in the mpirun line).
    Idempotent: flags already present are not duplicated.
    """
    parts = line.rstrip("\n").split()
    
    # Try to find "-l disabled" or "-l" to insert after, otherwise just append before any bash operators like ||
    try:
        idx = parts.index("-l")
        insert_pos = idx + 2 if idx + 1 < len(parts) else idx + 1
    except ValueError:
        try:
            # Fall back to finding the binary call
            idx = parts.index('"$BINARY"')
            insert_pos = idx + 1
        except ValueError:
            return line

    if "--no-output-cleanup" not in parts:
        parts.insert(insert_pos, "--no-output-cleanup")
        insert_pos += 1
    if "--restart-run" not in parts:
        parts.insert(insert_pos, "--restart-run")

    return " ".join(parts) + ("\n" if line.endswith("\n") else "")

def main():
    parser = argparse.ArgumentParser(description="Setup a split folder to restart from a spin-up split folder.")
    parser.add_argument("ctrl_split", type=Path, help="Path to the target split folder (e.g. Special_ctrl_Wetland_split)")
    parser.add_argument("--spin-split", type=Path, default=None, 
                        help="Path to the source split folder (e.g. Special_spin_Wetland_split). "
                             "If not provided, tries to infer by replacing 'ctrl' with 'spin' or 'Overshoot' with 'spin'.")
    parser.add_argument("--type", "-t", type=str, choices=["sp", "tr"], default="sp",
                        help="Type of restart file to use: 'sp' for restart-sp.nc, 'tr' for restart-tr.nc (default: sp).")
    args = parser.parse_args()

    ctrl_split = args.ctrl_split.resolve()
    
    if args.spin_split:
        spin_split = args.spin_split.resolve()
    else:
        # Infer spin-split name
        inferred_name = ctrl_split.name.replace("_ctrl_", "_spin_").replace("_Overshoot_", "_spin_")
        spin_split = ctrl_split.parent / inferred_name

    print(f"Target (ctrl) split: {ctrl_split}")
    print(f"Source (spin) split: {spin_split}")
    print(f"Restart file type: restart-{args.type}.nc")

    if not ctrl_split.exists():
        print(f"Error: Target directory does not exist: {ctrl_split}")
        sys.exit(1)
        
    if not spin_split.exists():
        print(f"Error: Source directory does not exist: {spin_split}")
        print("Please provide the path using --spin-split")
        sys.exit(1)

    batches = sorted([d for d in ctrl_split.glob("batch_*") if d.is_dir()])
    if not batches:
        print(f"Warning: No batch_* directories found in {ctrl_split}")
        sys.exit(0)

    copied = 0
    missing = 0
    patched_slurm = 0
    patched_config = 0

    for batch_dir in batches:
        batch_name = batch_dir.name
        print(f"\nProcessing {batch_name}...")
        
        restart_filename = f"restart-{args.type}.nc"

        # 1. Copy restart file
        src_restart = spin_split / batch_name / "output" / restart_filename
        dst_output = batch_dir / "output"
        dst_output.mkdir(parents=True, exist_ok=True)
        dst_restart = dst_output / restart_filename
        
        if src_restart.exists():
            shutil.copy2(src_restart, dst_restart)
            print(f"  [RESTART] Copied {restart_filename}")
            copied += 1
        else:
            print(f"  [WARN] Missing source restart file: {src_restart}")
            missing += 1

        # 2. Modify config.js
        config_path = batch_dir / "config" / "config.js"
        if config_path.exists():
            try:
                with open(config_path, "r") as f:
                    config = json.load(f)
                
                if "stage_settings" not in config:
                    config["stage_settings"] = {}
                
                if config["stage_settings"].get("restart_mode") != "restart":
                    config["stage_settings"]["restart_mode"] = "restart"
                    with open(config_path, "w") as f:
                        json.dump(config, f, indent=4)
                    print(f"  [CONFIG] Updated restart_mode to 'restart'")
                    patched_config += 1
                else:
                    print(f"  [CONFIG] restart_mode already 'restart'")
            except Exception as e:
                print(f"  [ERROR] Failed to update {config_path}: {e}")
        else:
            print(f"  [WARN] config.js not found in {batch_dir}")

        # 3. Modify slurm_runner.sh
        slurm_sh = batch_dir / "slurm_runner.sh"
        if slurm_sh.exists():
            text = slurm_sh.read_text()
            changed = False

            # Add --no-output-cleanup and --restart-run to mpirun line
            lines = text.splitlines(keepends=True)
            new_lines = []
            for line in lines:
                # We specifically only want to target the mpirun line invoking $BINARY
                # We must not accidentally target the `readelf` command which also uses $BINARY
                if '"$BINARY"' in line and ("mpirun" in line or "-f" in line) and "readelf" not in line:
                    updated = insert_restart_flags(line)
                    if updated != line:
                        line = updated
                        changed = True
                new_lines.append(line)
            text = "".join(new_lines)

            # Insert restart staging logic for local scratch before mpirun comment
            restart_stage_cmd = f'cp "$NFS_OUT/{restart_filename}" "$LOCAL_OUT/{restart_filename}"'

            if _RESTART_STAGE_COMMENT not in text:
                old_anchor = f"{_MPIRUN_COMMENT}\nmpirun"
                new_anchor = (
                    f"{_RESTART_STAGE_COMMENT}\n"
                    f"{restart_stage_cmd}\n\n"
                    f"{_MPIRUN_COMMENT}\nmpirun"
                )
                
                # Check for alternative anchors if the exact comment is missing or slightly different
                if old_anchor in text:
                    text = text.replace(old_anchor, new_anchor, 1)
                    changed = True
                else:
                    # Fallback: just prepend to the line that starts with mpirun
                    new_text = []
                    for line in text.splitlines(keepends=True):
                        if line.startswith("mpirun"):
                            new_text.append(f"{_RESTART_STAGE_COMMENT}\n{restart_stage_cmd}\n\n")
                            changed = True
                        new_text.append(line)
                    text = "".join(new_text)
            else:
                # If the comment is there, check if the cp command is up-to-date with the correct file
                new_text = []
                for line in text.splitlines(keepends=True):
                    if line.strip().startswith('cp "$NFS_OUT/restart-') and '"$LOCAL_OUT/restart-' in line:
                        if line.strip() != restart_stage_cmd:
                            new_text.append(restart_stage_cmd + "\n")
                            changed = True
                        else:
                            new_text.append(line)
                    else:
                        new_text.append(line)
                text = "".join(new_text)
                    
            if changed:
                slurm_sh.write_text(text)
                print(f"  [SLURM] Patched slurm_runner.sh for restart")
                patched_slurm += 1
            else:
                print(f"  [SLURM] slurm_runner.sh already has restart flags")
        else:
            print(f"  [WARN] slurm_runner.sh not found in {batch_dir}")

    print("\n=== Summary ===")
    print(f"Copied {restart_filename}:  {copied}")
    print(f"Missing restarts:      {missing}")
    print(f"Config files updated:  {patched_config}")
    print(f"Slurm scripts patched: {patched_slurm}")

if __name__ == "__main__":
    main()
