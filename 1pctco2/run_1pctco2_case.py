#!/usr/bin/env python3
"""
Run a WIEMIP 1pctCO2 case end to end on the Slurm cluster.

Steps (each is recorded in <output-path>/workflow_state.json and skipped when
already done, so the script can be re-run after a logout or a crash):

  setup    copy the case inputs from GCS (dvmdostem-wiemip/setup_1pctCO2_sim_files.py)
  split    bp batch split (rect, CMT0 filter, local scratch)
  stage    mirror the source split's restarts from GCS and remap them onto the
           new batch layout; cells without a usable source restart are masked out
  patch    slurm_runner.sh (stage restart into scratch + extra dvmdostem flags),
           config.js nfeed for the stages that run, ch4.nc aligned to the climate years
  submit   sbatch every batch that still has active cells
  monitor  poll squeue/sacct and run_status.nc; resubmit failed batches
  merge    merge_batches.py --no-restore (bp batch merge breaks on rect splits)
  plot     plot_merged.py -> all_merged/summary_plots.pdf

Helpers (prepare_split_run, remap_split_restarts, merge_batches, plot_merged) are
loaded from this script's folder.
  upload   gsutil rsync to the bucket folder derived from the case name (opt-in)

Example:
  python3 ~/Circumpolar_TEM_aux_scripts/1pctco2/run_1pctco2_case.py Special_bgc_WetlandOn \\
    --output-path /mnt/exacloud/$USER/Special_bgc_WetlandOn_split_rerun \\
    --restart-src gs://wiemip/SimulationOuput/RawOutput/ctrl/Special_ctrl_WetlandOn_split \\
    --nfeed false --dvm-args "--restart-run -p 0 -e 0 -s 0 -t 150 -n 0" --upload
"""
import argparse
import csv
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import netCDF4 as nc
import numpy as np

HOME = Path.home()
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from prepare_split_run import align_ch4_to_climate, batch_sort_key, patch_slurm_runner, submit  # noqa: E402
from plot_merged import make_pdf  # noqa: E402
from remap_split_restarts import remap  # noqa: E402

USER = os.environ.get("USER", "ejafarov_woodwellclimate_org")
EXACLOUD = Path("/mnt/exacloud") / USER
SETUP_SCRIPT = HOME / "dvmdostem-wiemip" / "setup_1pctCO2_sim_files.py"
CASES_CSV = HOME / "dvmdostem-wiemip" / "WIEMIP_1pctCO2_SimulationInputFiles.csv"
MERGE_SCRIPT = HERE / "merge_batches.py"
DEFAULT_GCS_ROOT = "gs://wiemip/SimulationOuput/RawOutput"
DEFAULT_SPLIT_ARGS = ("--split-mode rect --cells-per-batch 32 --min-cells-per-batch 16 "
                      "--cmt0-filter --no-max-cmt -sp compute --mpi-ranks 15 --localscratch")

STEPS = ["setup", "split", "stage", "patch", "submit", "monitor", "merge", "plot", "upload"]
STAGE_FLAGS = {"-p": "pr", "-e": "eq", "-s": "sp", "-t": "tr", "-n": "sc"}
STATE_FILE = "workflow_state.json"
MIRROR_DIR = "_restart_src"
MIRROR_FILES = {"batch_info.json": "batch_info.json", "input/run-mask.nc": "run-mask.nc",
                "output/run_status.nc": "run_status.nc"}

ACTIVE_STATES = {"PENDING", "RUNNING", "REQUEUED", "CONFIGURING", "COMPLETING", "RESIZING",
                 "SUSPENDED", "REQUEUE_HOLD", "REQUEUE_FED", "STAGE_OUT", "SIGNALING"}
FAILED_STATES = {"FAILED", "TIMEOUT", "NODE_FAIL", "OUT_OF_MEMORY", "CANCELLED", "BOOT_FAIL",
                 "PREEMPTED", "DEADLINE"}
STATUS_SUCCESS = 100


# --------------------------------------------------------------------------- helpers

class Workflow:
    def __init__(self, args):
        self.args = args
        self.out = args.output_path
        self.state_path = self.out / STATE_FILE
        self.log_path = self.out / "workflow.log"
        self.state = (json.loads(self.state_path.read_text()) if self.state_path.exists()
                      else {"case": args.case, "steps_done": [], "batches": {}})

    def log(self, msg):
        line = f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}"
        print(line, flush=True)
        if self.out.exists():
            with open(self.log_path, "a") as fh:
                fh.write(line + "\n")

    def save(self):
        tmp = self.state_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self.state, indent=1))
        tmp.replace(self.state_path)

    def run(self, cmd, **kw):
        self.log("$ " + " ".join(shlex.quote(str(c)) for c in cmd))
        subprocess.run([str(c) for c in cmd], check=True, **kw)

    def batch_dirs(self):
        return sorted((p for p in self.out.glob("batch_*") if p.is_dir() and p.name[6:].isdigit()),
                      key=batch_sort_key)

    def in_scope(self, name):
        only = self.args.only_batches
        return only is None or int(name.split("_")[1]) in only

    def binfo(self, name):
        return self.state["batches"].setdefault(name, {"status": "pending", "attempts": 0, "job_ids": []})


def parse_dvm_args(text):
    """Split '--restart-run -p 0 -e 0 -s 0 -t 150 -n 0' into stage years and extra flags."""
    tokens = shlex.split(text)
    years = {flag: 0 for flag in STAGE_FLAGS}
    extra = []
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if tok in STAGE_FLAGS:
            if i + 1 >= len(tokens):
                raise SystemExit(f"--dvm-args: {tok} needs a value")
            years[tok] = int(tokens[i + 1])
            i += 2
            continue
        extra.append(tok)
        i += 1
    return years, extra


def upload_folder_for(case):
    m = re.search(r"_cou_(gfdl|ipsl|ukesm)(_|$)", case) or re.search(r"_(gfdl|ipsl|ukesm)_cou(_|$)", case)
    if m:
        return f"{m.group(1)}_cou"
    for key in ("spin", "ctrl", "bgc"):
        if f"_{key}_" in case or case.endswith(f"_{key}"):
            return key
    if "_rad" in case:
        return "rad"
    return None


def expected_inputs(case):
    with open(CASES_CSV, newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        for row in reader:
            if row and row[0] == case:
                return [h for h in header[1:] if h != "."]
    raise SystemExit(f"case {case!r} not found in {CASES_CSV}")


def resolve_path(value, default):
    p = Path(os.path.expandvars(os.path.expanduser(value))) if value else default
    return p if p.is_absolute() else EXACLOUD / p


def gsutil_ok(*cmd):
    return subprocess.run(["gsutil", "-q", *cmd], capture_output=True).returncode == 0


def active_cells(batch_dir):
    with nc.Dataset(batch_dir / "input" / "run-mask.nc") as m:
        return np.ma.filled(m["run"][:], 0) > 0


def run_status_summary(batch_dir):
    """Return (ok, bad, missing_file) over the batch's active cells."""
    path = batch_dir / "output" / "run_status.nc"
    mask = active_cells(batch_dir)
    if not path.exists():
        return 0, int(mask.sum()), True
    with nc.Dataset(path) as s:
        st = np.ma.filled(s["run_status"][:], -9999)
    ok = int((st[mask] == STATUS_SUCCESS).sum())
    return ok, int(mask.sum()) - ok, False


# --------------------------------------------------------------------------- steps

def step_setup(wf):
    inp = wf.args.input_path
    needed = expected_inputs(wf.args.case)
    if all((inp / f).exists() for f in needed):
        wf.log(f"setup: all {len(needed)} inputs already in {inp}")
        return
    dest_parent = inp.parent
    wf.run([sys.executable, SETUP_SCRIPT, "--simulation", wf.args.case, "--dest-folder", dest_parent])
    case_dir = dest_parent / wf.args.case
    if case_dir != inp:
        inp.mkdir(parents=True, exist_ok=True)
        for f in needed:
            if (case_dir / f).exists():
                shutil.move(str(case_dir / f), inp / f)
        wf.log(f"setup: moved inputs from {case_dir} to {inp}")
    missing = [f for f in needed if not (inp / f).exists()]
    if missing:
        raise SystemExit(f"setup: inputs still missing in {inp}: {missing}")


def step_split(wf):
    y = wf.years
    cmd = ["bp", "batch", "split", "-i", wf.args.input_path, "-b", wf.out,
           *shlex.split(wf.args.split_args),
           "--p", y["-p"], "--e", y["-e"], "--s", y["-s"], "--t", y["-t"], "--n", y["-n"]]
    wf.run(cmd)
    if not (wf.out / "batch_layout.json").exists():
        raise SystemExit("split: batch_layout.json was not written; check the bp output above")
    wf.state["batches"] = {b.name: {"status": "pending", "attempts": 0, "job_ids": []}
                           for b in wf.batch_dirs()}
    wf.log(f"split: {len(wf.state['batches'])} batches")


def _mirror_one(src_root, batch, dst_root, restart_name, synth_info):
    final = dst_root / batch
    if all((final / f).exists() for f in (*MIRROR_FILES.values(), restart_name)):
        return batch, True
    tmp = dst_root / f".{batch}.part"
    tmp.mkdir(parents=True, exist_ok=True)
    files = dict(MIRROR_FILES, **{f"output/{restart_name}": restart_name})
    if synth_info is not None:
        files.pop("batch_info.json")
        (tmp / "batch_info.json").write_text(json.dumps(synth_info))
    for rel, name in files.items():
        if not (tmp / name).exists() and not gsutil_ok("cp", f"{src_root}/{batch}/{rel}", str(tmp / name)):
            shutil.rmtree(tmp, ignore_errors=True)
            return batch, False
    if final.exists():
        shutil.rmtree(final)
    tmp.rename(final)
    return batch, True


def step_stage(wf):
    src_root = wf.args.restart_src.rstrip("/")
    mirror = wf.out / MIRROR_DIR
    mirror.mkdir(exist_ok=True)

    listing = subprocess.run(["gsutil", "ls", f"{src_root}/"], capture_output=True, text=True, check=True)
    src_batches = sorted({Path(u.rstrip("/")).name for u in listing.stdout.split()
                          if re.fullmatch(r"batch_\d+", Path(u.rstrip("/")).name)},
                         key=lambda n: int(n.split("_")[1]))
    if not src_batches:
        raise SystemExit(f"stage: no batch_* folders under {src_root}")

    # A bp-style source has batch_layout.json instead of per-batch batch_info.json;
    # synthesise the inclusive-bounds info so the same remap handles both layouts.
    synth = {}
    tmp_layout = mirror / "source_batch_layout.json"
    if gsutil_ok("cp", f"{src_root}/batch_layout.json", str(tmp_layout)):
        lay = json.loads(tmp_layout.read_text())
        for i, (y0, y1, x0, x1) in enumerate(lay["blocks"]):
            synth[f"batch_{i}"] = {"min_y": y0, "max_y": y1 - 1, "min_x": x0, "max_x": x1 - 1,
                                   "global_Y": lay["Y"], "global_X": lay["X"]}
        same = lay["blocks"] == json.loads((wf.out / "batch_layout.json").read_text())["blocks"]
        wf.log(f"stage: source uses batch_layout.json ({'same' if same else 'different'} layout)")
    else:
        wf.log("stage: source uses legacy batch_info.json layout; remapping cell by cell")

    wf.log(f"stage: mirroring {len(src_batches)} source batches into {mirror}")
    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(lambda b: _mirror_one(src_root, b, mirror, wf.args.restart_name, synth.get(b)),
                              src_batches))
    bad = [b for b, ok in results if not ok]
    if bad:
        wf.log(f"stage: WARNING {len(bad)} source batches lack restart/status files and were left out "
               f"(their cells will be masked): {', '.join(bad)}")

    report = remap(wf.out, mirror, wf.args.restart_name, mask_incomplete=True, mask_missing=True)
    # Cells masked by an earlier stage run are no longer active, so keep the old entries.
    masked_path = wf.out / "masked_cells.txt"
    header = "batch\tglobal_y\tglobal_x\treason"
    masked_lines = masked_path.read_text().splitlines()[1:] if masked_path.exists() else []
    for bi, r in sorted(report.items()):
        name = f"batch_{bi}"
        masked_lines += [f"{name}\t{y}\t{x}\t{reason}" for y, x, reason in r["masked"]]
        if r["cells"] == 0:
            wf.binfo(name)["status"] = "skipped"
    masked_lines = list(dict.fromkeys(masked_lines))
    masked_path.write_text("\n".join([header, *masked_lines]) + "\n")
    total = sum(r["cells"] for r in report.values())
    wf.state["masked_cells"] = len(masked_lines)
    wf.log(f"stage: restarts for {total} cells; masked {len(masked_lines)} cells "
           f"(see masked_cells.txt); {sum(r['cells'] == 0 for r in report.values())} batches skipped")


def set_nfeed(batch_dir, stages, value):
    cfg_path = batch_dir / "config" / "config.js"
    cfg = json.loads(cfg_path.read_text())
    changed = False
    for st in stages:
        if cfg["stage_settings"][st].get("nfeed") != value:
            cfg["stage_settings"][st]["nfeed"] = value
            changed = True
    if changed:
        cfg_path.write_text(json.dumps(cfg, indent=2) + "\n")
    return changed


def step_patch(wf):
    stages = [STAGE_FLAGS[f] for f, n in wf.years.items() if n > 0]
    counts = {"runner": 0, "nfeed": 0, "ch4": 0}
    for b in wf.batch_dirs():
        if wf.binfo(b.name)["status"] == "skipped":
            continue
        counts["runner"] += patch_slurm_runner(b, wf.extra_flags)
        if wf.args.nfeed is not None:
            counts["nfeed"] += set_nfeed(b, stages, wf.args.nfeed)
        counts["ch4"] += align_ch4_to_climate(b)
    wf.log(f"patch: runner {counts['runner']}, nfeed={wf.args.nfeed} in {stages} for {counts['nfeed']}, "
           f"ch4 rewritten {counts['ch4']} (extra dvmdostem flags: {' '.join(wf.extra_flags) or 'none'})")


def _submit(wf, b):
    info = wf.binfo(b.name)
    job = submit(b)
    info["job_ids"].append(job)
    info["attempts"] += 1
    info["status"] = "submitted"
    wf.save()
    wf.log(f"submit: {b.name} -> job {job} (attempt {info['attempts']})")


def step_submit(wf):
    n = 0
    for b in wf.batch_dirs():
        if not wf.in_scope(b.name):
            continue
        info = wf.binfo(b.name)
        if info["status"] == "failed" and wf.args.retry_failed:
            clean_for_resubmit(wf, b)
            info["status"], info["attempts"] = "pending", 0
        if info["status"] == "pending":
            _submit(wf, b)
            n += 1
    wf.log(f"submit: {n} jobs submitted")


def job_states(job_ids):
    """Latest Slurm state per job id: squeue for live jobs, sacct for finished ones."""
    if not job_ids:
        return {}
    ids = ",".join(job_ids)
    states = {}
    q = subprocess.run(["squeue", "-h", "-j", ids, "-o", "%i %T"], capture_output=True, text=True)
    for line in q.stdout.splitlines():
        jid, st = line.split()
        states[jid] = st
    rest = [j for j in job_ids if j not in states]
    if rest:
        a = subprocess.run(["sacct", "-X", "-n", "-P", "-j", ",".join(rest), "--format=JobID,State"],
                           capture_output=True, text=True)
        for line in a.stdout.splitlines():
            jid, st = line.split("|")[:2]
            states[jid] = st.split()[0]
    return states


def clean_for_resubmit(wf, b):
    info = wf.binfo(b.name)
    info.pop("ok_cells", None)
    info.pop("bad_cells", None)
    out = b / "output"
    for f in out.iterdir():
        if f.name != wf.args.restart_name:
            shutil.rmtree(f) if f.is_dir() else f.unlink()
    logs = wf.out / "logs"
    idx = b.name.split("_")[1]
    attempt = wf.binfo(b.name)["attempts"]
    for ext in ("out", "err"):
        log = logs / f"batch-{idx}.{ext}"
        if log.exists():
            log.rename(logs / f"batch-{idx}.attempt{attempt}.{ext}")


def step_monitor(wf):
    dirs = {b.name: b for b in wf.batch_dirs() if wf.in_scope(b.name)}
    while True:
        live = {n: wf.binfo(n)["job_ids"][-1] for n in dirs if wf.binfo(n)["status"] == "submitted"}
        states = job_states(list(live.values()))
        for name, jid in live.items():
            st = states.get(jid)
            if st is None or st in ACTIVE_STATES:
                continue
            info = wf.binfo(name)
            reason = None
            if st == "COMPLETED":
                ok, bad, no_file = run_status_summary(dirs[name])
                info["ok_cells"], info["bad_cells"] = ok, bad
                if no_file:
                    reason = "COMPLETED but run_status.nc missing"
                elif bad and not wf.args.allow_failed_cells:
                    reason = f"COMPLETED with {bad} failed/unfinished cells"
                else:
                    info["status"] = "done"
                    wf.log(f"monitor: {name} done ({ok} ok, {bad} bad cells)")
            elif st in FAILED_STATES:
                reason = f"job {jid} {st}"
            else:
                wf.log(f"monitor: {name} job {jid} in unexpected state {st}; waiting")
                continue
            if reason:
                if info["attempts"] > wf.args.max_retries:
                    info["status"] = "failed"
                    wf.log(f"monitor: {name} FAILED permanently: {reason} (attempts {info['attempts']})")
                else:
                    wf.log(f"monitor: {name} {reason}; resubmitting")
                    clean_for_resubmit(wf, dirs[name])
                    _submit(wf, dirs[name])
        wf.save()

        counts = {}
        for n in dirs:
            counts[wf.binfo(n)["status"]] = counts.get(wf.binfo(n)["status"], 0) + 1
        ok_cells = sum(wf.binfo(n).get("ok_cells", 0) for n in dirs)
        bad_cells = sum(wf.binfo(n).get("bad_cells", 0) for n in dirs if wf.binfo(n)["status"] != "submitted")
        running = sum(1 for n, j in live.items() if states.get(j) == "RUNNING")
        wf.log(f"monitor: {len(dirs)} batches | running {running} | submitted {counts.get('submitted', 0)} | "
               f"done {counts.get('done', 0)} | failed {counts.get('failed', 0)} | "
               f"skipped {counts.get('skipped', 0)} | pending {counts.get('pending', 0)} | "
               f"ok cells {ok_cells} | bad cells {bad_cells}")

        if counts.get("submitted", 0) == 0:
            break
        time.sleep(wf.args.poll)

    failed = [n for n in dirs if wf.binfo(n)["status"] == "failed"]
    pending = [n for n in dirs if wf.binfo(n)["status"] == "pending"]
    if failed or pending:
        raise SystemExit(f"monitor: not all batches finished (failed: {failed or 'none'}; "
                         f"never submitted: {pending or 'none'}). Fix them, or continue "
                         f"anyway with --from-step merge.")


def step_merge(wf):
    cmd = [sys.executable, MERGE_SCRIPT, "-b", wf.out, "--no-restore"]
    if wf.args.skip_existing_merge:
        cmd.append("--skip-existing")
    wf.run(cmd)


def step_plot(wf):
    # bp batch plot cannot handle the (time, pft|layer, y, x) files and needs ~14 GB,
    # which gets it killed on the login node.
    wf.log(f"plot: {wf.out / 'all_merged'} -> summary_plots.pdf")
    make_pdf(wf.out / "all_merged", variables=wf.args.plot_vars, title=f"{wf.out.name}: ")


def step_upload(wf):
    if not wf.upload_dest:
        wf.log("upload: not requested (use --upload or --upload-to)")
        return
    wf.run(["gsutil", "-m", "rsync", "-r", "-x", rf"^{MIRROR_DIR}/.*", wf.out, wf.upload_dest])


STEP_FUNCS = {"setup": step_setup, "split": step_split, "stage": step_stage, "patch": step_patch,
              "submit": step_submit, "monitor": step_monitor, "merge": step_merge,
              "plot": step_plot, "upload": step_upload}


# --------------------------------------------------------------------------- main

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("case", help="Case name from WIEMIP_1pctCO2_SimulationInputFiles.csv, e.g. Special_bgc_WetlandOn")
    ap.add_argument("--output-path", "--output_path", dest="output_path",
                    help="Run folder on exacloud (default /mnt/exacloud/$USER/<case>_split); "
                         "relative paths are taken under /mnt/exacloud/$USER")
    ap.add_argument("--input-path", "--input_path", dest="input_path",
                    help="Case input folder (default /mnt/exacloud/$USER/<case>)")
    ap.add_argument("--restart-src", help="GCS split folder with batch_*/output/<restart-name>, e.g. "
                                          "gs://wiemip/SimulationOuput/RawOutput/ctrl/Special_ctrl_WetlandOn_split")
    ap.add_argument("--restart-name", default="restart-sp.nc")
    ap.add_argument("--nfeed", choices=["true", "false"],
                    help="Set stage_settings.<stage>.nfeed for every stage that runs (default: leave as is)")
    ap.add_argument("--dvm-args", default="--restart-run -p 0 -e 0 -s 0 -t 150 -n 0",
                    help="dvmdostem stage years plus extra flags (default: %(default)s)")
    ap.add_argument("--split-args", default=DEFAULT_SPLIT_ARGS, help="bp batch split options (default: %(default)s)")
    ap.add_argument("--upload", action="store_true",
                    help="Upload to <gcs-root>/<folder from case name>/<output folder name>")
    ap.add_argument("--upload-to", help="Explicit gs:// prefix; the output folder name is appended")
    ap.add_argument("--gcs-root", default=DEFAULT_GCS_ROOT)
    ap.add_argument("--from-step", choices=STEPS, help="Re-run this step and every later one")
    ap.add_argument("--only-step", choices=STEPS, help="Run only this step")
    ap.add_argument("--dry-run", action="store_true", help="Stop after the patch step (nothing is submitted)")
    ap.add_argument("--only-batches", nargs="*", type=int, help="Limit submit/monitor to these batch indices")
    ap.add_argument("--max-retries", type=int, default=3, help="Resubmits per batch (default: %(default)s)")
    ap.add_argument("--poll", type=int, default=300, help="Monitor poll interval in seconds (default: %(default)s)")
    ap.add_argument("--retry-failed", action="store_true",
                    help="Resubmit batches that previously exhausted their retries")
    ap.add_argument("--allow-failed-cells", action="store_true",
                    help="Accept a COMPLETED batch even if some cells did not reach status 100")
    ap.add_argument("--skip-existing-merge", action="store_true", help="Pass --skip-existing to merge_batches.py")
    ap.add_argument("--plot-vars", nargs="*", help="Variables to plot, e.g. ALD GPP NPP (default: all merged files)")
    ap.add_argument("--force", action="store_true",
                    help="Allow using an output folder that has batches but no workflow_state.json")
    args = ap.parse_args(argv)

    args.output_path = resolve_path(args.output_path, EXACLOUD / f"{args.case}_split")
    args.input_path = resolve_path(args.input_path, EXACLOUD / args.case)
    args.nfeed = None if args.nfeed is None else args.nfeed == "true"
    if args.from_step and args.only_step:
        ap.error("use either --from-step or --only-step")
    return args


def main(argv=None):
    args = parse_args(argv)
    wf = Workflow(args)
    wf.years, wf.extra_flags = parse_dvm_args(args.dvm_args)

    has_batches = args.output_path.exists() and any(args.output_path.glob("batch_*"))
    if has_batches and not wf.state_path.exists() and not args.force:
        raise SystemExit(f"{args.output_path} already has batch folders but no {STATE_FILE}; "
                         "refusing to overwrite an earlier run. Use --force to reuse it; note that "
                         "the split step recreates the batches unless you start later with "
                         "--from-step/--only-step")
    args.output_path.mkdir(parents=True, exist_ok=True)

    if args.upload_to:
        wf.upload_dest = f"{args.upload_to.rstrip('/')}/{args.output_path.name}"
    elif args.upload:
        folder = upload_folder_for(args.case)
        if folder is None:
            raise SystemExit(f"cannot derive the bucket folder from {args.case!r}; pass --upload-to")
        wf.upload_dest = f"{args.gcs_root.rstrip('/')}/{folder}/{args.output_path.name}"
    else:
        wf.upload_dest = None

    if args.only_step:
        steps = [args.only_step]
    else:
        steps = STEPS[STEPS.index(args.from_step):] if args.from_step else STEPS
        if args.dry_run:
            steps = [s for s in steps if STEPS.index(s) <= STEPS.index("patch")]
        elif args.only_batches is not None:
            # Merging a subset would mark merge/plot done for the later full run.
            steps = [s for s in steps if STEPS.index(s) <= STEPS.index("monitor")]
    forced = set(steps) if (args.only_step or args.from_step) else set()
    if "stage" in steps and not args.restart_src and ("stage" in forced or "stage" not in wf.state["steps_done"]):
        raise SystemExit("--restart-src is required for the stage step")

    wf.log(f"case {args.case}")
    wf.log(f"  input  : {args.input_path}")
    wf.log(f"  output : {args.output_path}")
    wf.log(f"  restart: {args.restart_src or '-'} ({args.restart_name})")
    wf.log(f"  years  : " + " ".join(f"{k} {v}" for k, v in wf.years.items())
           + f" | extra flags: {' '.join(wf.extra_flags) or 'none'} | nfeed: {args.nfeed}")
    wf.log(f"  upload : {wf.upload_dest or 'no'}")
    wf.log(f"  steps  : {' '.join(steps)}")
    wf.state.setdefault("config", {}).update(
        {"input_path": str(args.input_path), "restart_src": args.restart_src, "dvm_args": args.dvm_args,
         "nfeed": args.nfeed, "split_args": args.split_args})
    wf.save()

    for step in steps:
        # Submit/monitor track progress per batch, so they are always re-entered.
        if step in wf.state["steps_done"] and step not in forced and step not in ("submit", "monitor"):
            wf.log(f"== {step}: already done, skipping")
            continue
        wf.log(f"== {step}")
        STEP_FUNCS[step](wf)
        if step not in wf.state["steps_done"]:
            wf.state["steps_done"].append(step)
        wf.save()
    wf.log("finished: " + " ".join(steps))


if __name__ == "__main__":
    main()
