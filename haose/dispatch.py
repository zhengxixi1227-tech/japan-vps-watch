#!/usr/bin/env python3
"""Bulk slot-filler dispatcher (runs in the haose-bulk-dispatch
workflow, every 5 min): count fetch jobs currently queued/running
across in-progress bulk runs; free = 50 - running. If free > 0 and
claimable legs remain (via `bulk.py status`), dispatch a new
haose-bulk run with roads = min(free, claimable). Total concurrent
fetch jobs are capped at 50. Does nothing if nothing is free or no
legs remain. Dry-run with DRY_RUN=1 (counts and prints, never
dispatches). Uses the gh CLI (preinstalled on ubuntu runners) with
GH_TOKEN. Stdlib only otherwise.
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

MAX_JOBS = 50
WORKFLOW = "haose-bulk.yml"
REPO = os.environ.get("REPO", "zhengxixi1227-tech/japan-vps-watch")
DRY_RUN = os.environ.get("DRY_RUN", "") == "1"
# a run created this recently has jobs not yet visible in the API;
# wait for the next cycle instead of over-dispatching
RECENT_RUN_GUARD = 120


def log(msg):
    print("DISPATCH %s" % msg, flush=True)


def gh(*args):
    r = subprocess.run(["gh", "api"] + list(args), capture_output=True,
                       text=True, timeout=120)
    if r.returncode != 0:
        raise RuntimeError("gh api %s failed: %s"
                           % (args, r.stderr[-300:]))
    return json.loads(r.stdout) if r.stdout.strip() else {}


def main():
    runs = []
    for st in ("in_progress", "queued"):
        try:
            d = gh("repos/%s/actions/workflows/%s/runs?status=%s&per_page=100"
                   % (REPO, WORKFLOW, st))
        except Exception as e:
            log("list runs failed: %s" % e)
            return 1
        runs.extend(d.get("workflow_runs", []))
    if not runs:
        log("no in-progress bulk runs")
        running = 0
    else:
        newest = max(runs, key=lambda r: r.get("created_at", ""))
        try:
            age = time.time() - datetime.strptime(
                newest["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(
                    tzinfo=timezone.utc).timestamp()
        except Exception:
            age = 9999
        if age < RECENT_RUN_GUARD:
            log("newest bulk run %s created %.0fs ago; waiting a cycle"
                % (newest.get("id"), age))
            return 0
        running = 0
        for r in runs:
            try:
                jobs = gh("repos/%s/actions/runs/%s/jobs?per_page=100"
                          % (REPO, r["id"]),
                          "--paginate")
            except Exception as e:
                log("list jobs for run %s failed: %s" % (r.get("id"), e))
                return 1
            for j in jobs.get("jobs", []):
                if (j.get("name", "").startswith("fetch")
                        and j.get("status") in ("queued", "in_progress")):
                    running += 1
    free = MAX_JOBS - running
    log("running fetch jobs=%d free slots=%d" % (running, free))
    if free <= 0:
        log("no free slots; nothing to do")
        return 0
    # claimable legs: unfinished and not held by a live claim
    r = subprocess.run([sys.executable, "haose/bulk.py", "status"],
                       capture_output=True, text=True, timeout=300)
    try:
        st = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        log("bulk.py status failed: %s" % (r.stdout + r.stderr)[-300:])
        return 1
    claimable = int(st.get("claimable", 0))
    log("legs: done=%d unfinished=%d claimable=%d"
        % (st.get("done", 0), st.get("unfinished", 0), claimable))
    if claimable <= 0:
        log("no claimable legs; nothing to do")
        return 0
    roads = min(free, claimable)
    log("dispatching haose-bulk with roads=%d" % roads)
    if DRY_RUN:
        log("DRY_RUN: not dispatching")
        return 0
    try:
        gh("-X", "POST",
           "repos/%s/actions/workflows/%s/dispatches" % (REPO, WORKFLOW),
           "-f", "ref=main", "-f", "inputs[roads]=%d" % roads)
    except Exception as e:
        log("dispatch failed: %s" % e)
        return 1
    log("dispatched")
    return 0


if __name__ == "__main__":
    sys.exit(main())
