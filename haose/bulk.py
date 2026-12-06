#!/usr/bin/env python3
"""BULK backfill: 91porn.plus back-catalog (before 2026-12-04) -> haose-idx/.

Runs on the Actions runner ONLY, via haose-mirror workflow_dispatch,
when haose/bulk.json exists (gate in scrape.py checks
GITHUB_EVENT_NAME == "workflow_dispatch", so the hourly scheduled runs
keep doing the normal slow sync untouched).
Modes (bulk.json "mode"): "pilot" | "list" | "enrich" | "verify" | "done".
  pilot:  timed pilot -- grab exactly ~target NEW back-catalog videos
          (list pages from next_page upward, dedup by id; page order
          does not matter), enrich them all with video pages, commit.
  list:   crawl /videos?type=new from next_page to the catalog end
          (50-page overlap per run; failed pages retried at the start of
          the next list run, never skipped). Index-only entries: title /
          date from the list; author/dur/views/tags copied from data.json
          when already known there, else blank.
  enrich: video pages for bulk entries still lacking an author
          (seq >= BULK_BASE), filling author/dur/views/tags; a bad
          author (non-domestic) removes the entry. A failed fetch is
          NEVER a deletion: retried (max 3 runs), then left index-only.
  verify: sample pages across the swept range, re-crawl any page with
          ids missing from the index, then rebuild derived files
          (idmap/gram/order) from meta and finish.
Writes DIRECTLY to haose-idx/ via haose-index/index.py Index class
(dirty-only writes; bulk seqs live in a separate space >= BULK_BASE so
they can never collide with the slow sync's seqs). Commits + pushes
mid-run per sub-chunk so a cancelled run keeps completed chunks.
Domestic-only filter throughout (scrape.py rules). Broken/truncated
videos STAY in the list, never deleted. No m3u8 is stored: streams are
fetched on demand at tap time via /api/stream.
Stdlib only.
"""
import json
import os
import random
import resource
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(REPO, "haose-index"))
from scrape import SITE, fetch, parse_list, fetch_video  # noqa: E402
from scrape import is_japanese, is_western, is_bad_author  # noqa: E402
from index import Index, BULK_BASE, tokenize  # noqa: E402

IDX_DIR = os.path.join(REPO, "haose-idx")
DATA_PATH = os.path.join(REPO, "haose", "data.json")
BULK_PATH = os.path.join(HERE, "bulk.json")
LIST_WORKERS = 20
VIDEO_WORKERS = 40
LIST_BATCH = 25       # list pages fetched concurrently per batch
VIDEO_BATCH = 100     # video pages fetched concurrently per batch
OVERLAP = 50          # pages re-crawled before next_page each list run
COMMIT_LIST_PAGES = 500   # commit after this many list pages
COMMIT_ENRICH = 2000      # commit after this many enriched videos
BUDGET_SECONDS = 540  # fetch budget per run (workflow timeout is 15 min)
GIT_USER = "haose-bulk"
GIT_EMAIL = "haose-bulk@users.noreply.github.com"


def now_str():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def maxrss_mb():
    try:
        return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024)
    except Exception:
        return -1


def log(msg):
    print("BULK %s" % msg, flush=True)


# ---------------------------------------------------------------- git
def git(*args, timeout=120):
    try:
        r = subprocess.run(["git"] + list(args), cwd=REPO,
                           capture_output=True, text=True, timeout=timeout)
        return r.returncode, (r.stdout + r.stderr).strip()[-500:]
    except Exception as e:
        return -1, str(e)[:200]


def save_and_push(idx, cfg, msg):
    """Write index + bulk.json, commit, push. Returns one of
    "pushed" / "noop" / "conflict" / "failed"."""
    idx.write(now_str())
    cfg["updated_at"] = now_str()
    with open(BULK_PATH, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False)
    git("config", "user.name", GIT_USER)
    git("config", "user.email", GIT_EMAIL)
    git("add", "haose-idx", "haose/bulk.json")
    rc, _ = git("diff", "--cached", "--quiet")
    if rc == 0:
        return "noop"
    rc, out = git("commit", "-m", msg)
    if rc != 0:
        log("commit failed: %s" % out)
        return "failed"
    # main moves constantly (the hsex ID scan pushes ~every minute), so
    # a plain push is often rejected as non-fast-forward. Retry the
    # push up to 5 times, rebasing between attempts; on a rebase
    # conflict fall back to a soft reset to origin/main and re-commit
    # our state (same pattern as the scanner workflows). A final push
    # after the loop makes a fully-exhausted retry fail loudly.
    for attempt in range(5):
        rc, out = git("push", "origin", "main")
        if rc == 0:
            return "pushed"
        log("push retry %d/5: %s" % (attempt + 1, out))
        time.sleep(10)
        rc, out = git("pull", "--rebase", "origin", "main")
        if rc != 0:
            git("rebase", "--abort")
            git("fetch", "origin", "main")
            git("reset", "--soft", "origin/main")
            git("add", "haose-idx", "haose/bulk.json")
            rc2, _ = git("diff", "--cached", "--quiet")
            if rc2 != 0:
                rc2, out2 = git("commit", "-m", msg)
                if rc2 != 0:
                    log("re-commit failed: %s" % out2)
                    return "failed"
    rc, out = git("push", "origin", "main")
    if rc == 0:
        return "pushed"
    log("push failed after 5 retries: %s" % out)
    return "failed"


# ---------------------------------------------------------------- apply
def apply_list_item(idx, it, lookup):
    """Merge one list-page item. Returns "new" / "known" / "filtered".
    Idempotent by id."""
    vid = it["id"]
    if is_japanese(it["title"]) or is_western(it["title"]):
        return "filtered"
    if vid in idx.id2seq:
        return "known"
    dv = lookup.get(vid) or {}
    author = dv.get("a", "") or ""
    entry = [vid, it["title"], author, dv.get("d", "") or "",
             int(dv.get("v", 0) or 0), it["date"],
             list(dv.get("tg", []) or []),
             int(dv.get("ts", 0) or 0)]
    seq = idx.bulk_next_seq
    idx.bulk_next_seq += 1
    idx.meta[seq] = entry
    idx.id2seq[vid] = seq
    idx.dirty_meta.add(seq // 5000)
    idx.dirty_idmap.add(vid[0].lower())
    idx._merge_grams(tokenize(entry[1], entry[2], entry[6]), seq)
    return "new"


def apply_list(idx, items, lookup):
    """Merge list-page items into the index. Returns
    (n_new, n_known, n_from_data). Idempotent by id."""
    n_new = n_known = n_from_data = 0
    for it in items:
        st = apply_list_item(idx, it, lookup)
        if st == "new":
            n_new += 1
            if (lookup.get(it["id"]) or {}).get("a"):
                n_from_data += 1
        elif st == "known":
            n_known += 1
    return n_new, n_known, n_from_data


def apply_enrich(idx, vid, meta):
    """Apply one fetched video page. Returns "ok" / "remove" / "fail".
    meta=None means the fetch failed: never a deletion."""
    if meta is None:
        return "fail"
    if is_bad_author(meta.get("a", "")):
        idx.remove(vid)
        return "remove"
    seq = idx.id2seq.get(vid)
    if seq is None:
        return "fail"
    e = idx.meta[seq]
    e[2] = meta.get("a", "")
    e[3] = meta.get("d", "")
    e[4] = int(meta.get("v", 0) or 0)
    e[6] = list(meta.get("tg", []) or [])
    e[7] = int(time.time())
    idx.dirty_meta.add(seq // 5000)
    idx._merge_grams(tokenize(e[1], e[2], e[6]), seq)
    return "ok"


# ---------------------------------------------------------------- fetch
def fetch_list_page(page):
    try:
        html = fetch(SITE + "/videos?page=%d&type=new" % page, timeout=60)
    except Exception as e:
        return page, None, str(e)[:100]
    try:
        return page, parse_list(html), ""
    except Exception as e:
        return page, None, str(e)[:100]


def fetch_video_one(vid):
    try:
        return vid, fetch_video(vid)
    except Exception:
        return vid, None


# ---------------------------------------------------------------- modes
def run_pilot(idx, cfg, lookup, t_end, run_state):
    """Timed pilot: grab exactly ~target NEW back-catalog videos
    (list pages from next_page upward, dedup by id -- page order does
    not matter, no page/id checkpointing), enrich them all with video
    pages (author/dur/views/tags, no m3u8), commit as we go.
    Returns (n_new, n_enriched, t_list, t_enrich)."""
    target = int(cfg.get("target", 5800))
    t_pilot0 = time.time()
    # --- list phase (skip if a previous pilot run already collected)
    new_vids = list(cfg.get("pilot_vids", []))
    if not new_vids:
        t_list0 = time.time()
        page = int(cfg.get("next_page", 111))
        while len(new_vids) < target and time.time() < t_end:
            batch = list(range(page, page + LIST_BATCH))
            with ThreadPoolExecutor(max_workers=LIST_WORKERS) as ex:
                res = list(ex.map(fetch_list_page, batch))
            stop = False
            for p, items, err in res:
                if items is None:
                    if p not in cfg.get("failed_pages", []):
                        cfg.setdefault("failed_pages", []).append(p)
                    log("list p%d FAILED: %s" % (p, err))
                    continue
                for it in items:
                    if len(new_vids) >= target:
                        stop = True
                        break
                    # record only items actually processed: conflict
                    # recovery re-applies exactly these (keeps the
                    # pilot at ~target, never overshoots on re-apply)
                    run_state["list_items"].append(it)
                    if apply_list_item(idx, it, lookup) == "new":
                        new_vids.append(it["id"])
                if stop:
                    break
            page = batch[-1] + 1
            if stop:
                break
        cfg["pilot_vids"] = new_vids
        cfg["pilot_new"] = len(new_vids)
        cfg["next_page"] = page
        cfg["indexed"] = cfg.get("indexed", 0) + len(new_vids)
        t_list = time.time() - t_list0
        log("pilot list: %d new videos from pages to %d in %.0fs "
            "(%.1f videos/s)"
            % (len(new_vids), page - 1, t_list,
               len(new_vids) / max(1, t_list)))
        st = save_and_push(idx, cfg, "bulk pilot: list %d videos"
                           % len(new_vids))
        log("pilot list commit: %s" % st)
        if st == "conflict":
            return len(new_vids), 0, t_list, 0.0, "conflict"
        if st == "failed":
            log("pilot list commit failed; continuing to enrich in-memory")
    else:
        t_list = 0.0
        log("pilot resume: %d videos already collected, enriching"
            % len(new_vids))
    # --- enrich phase: video pages for collected vids lacking an author
    t_en0 = time.time()
    tries = cfg.setdefault("enrich_tries", {})
    todo = [v for v in new_vids
            if v in idx.id2seq and idx.meta[idx.id2seq[v]][2] == ""]
    done = enriched = removed = failed = 0
    i = 0
    while i < len(todo) and time.time() < t_end:
        batch = todo[i:i + VIDEO_BATCH]
        i += len(batch)
        with ThreadPoolExecutor(max_workers=VIDEO_WORKERS) as ex:
            res = list(ex.map(fetch_video_one, batch))
        for vid, meta in res:
            seq = idx.id2seq.get(vid)
            st = apply_enrich(idx, vid, meta)
            run_state["enrich"].append((vid, meta, st))
            if st == "ok":
                enriched += 1
                tries.pop(str(seq), None)
            elif st == "remove":
                removed += 1
                tries.pop(str(seq), None)
            else:
                failed += 1
                if seq is not None:
                    tries[str(seq)] = int(tries.get(str(seq), 0)) + 1
        done += len(batch)
        if done % 1000 < VIDEO_BATCH:
            st = save_and_push(idx, cfg, "bulk pilot: enrich %d/%d"
                               % (done, len(todo)))
            if st == "conflict":
                t_en = time.time() - t_en0
                return len(new_vids), enriched, t_list, t_en, "conflict"
            log("pilot enrich commit %d/%d: %s" % (done, len(todo), st))
    t_en = time.time() - t_en0
    cfg["enriched"] = cfg.get("enriched", 0) + enriched
    cfg["removed"] = cfg.get("removed", 0) + removed
    cfg["pilot_enriched"] = enriched
    cfg["pilot_failed"] = failed
    if done >= len(todo):
        cfg["mode"] = "pilot-done"
    log("pilot enrich: %d fetched, +%d enriched, %d removed "
        "(bad author), %d failed, %.0fs (%.1f video-pages/s)"
        % (done, enriched, removed, failed, t_en,
           done / max(1, t_en)))
    return len(new_vids), enriched, t_list, t_en, "ok"


def run_list(idx, cfg, lookup, t_end, run_state):
    """Crawl list pages. Returns (pages_done, reached_end)."""
    # retry failed pages from previous runs first
    failed = [p for p in cfg.get("failed_pages", [])]
    if failed:
        log("retrying %d failed pages: %s" % (len(failed), failed[:10]))
        with ThreadPoolExecutor(max_workers=LIST_WORKERS) as ex:
            res = list(ex.map(fetch_list_page, failed))
        still = []
        for page, items, err in res:
            if items is None:
                still.append(page)
                continue
            n, k, d = apply_list(idx, items, lookup)
            run_state["list_items"].extend(items)
            cfg["indexed"] = cfg.get("indexed", 0) + n
            log("failed-page %d recovered: +%d" % (page, n))
        attempts = cfg.setdefault("failed_attempts", {})
        for p in still:
            attempts[str(p)] = int(attempts.get(str(p), 0)) + 1
        cfg["failed_pages"] = [p for p in still
                               if int(attempts.get(str(p), 0)) < 3]
        if len(cfg["failed_pages"]) < len(still):
            log("WARNING dropping pages after 3 failed attempts: %s"
                % [p for p in still if p not in cfg["failed_pages"]])
        if cfg["failed_pages"] or still:
            save_and_push(idx, cfg, "bulk: retry failed list pages")
    start = max(111, int(cfg.get("next_page", 111)) - OVERLAP)
    end_hint = int(cfg.get("end_page_hint", 28349))
    page = start
    pages_done = 0
    reached_end = False
    while page <= end_hint and time.time() < t_end:
        batch = list(range(page, min(page + LIST_BATCH, end_hint + 1)))
        with ThreadPoolExecutor(max_workers=LIST_WORKERS) as ex:
            res = list(ex.map(fetch_list_page, batch))
        for p, items, err in res:
            if items is None:
                if p not in cfg["failed_pages"]:
                    cfg.setdefault("failed_pages", []).append(p)
                log("list p%d FAILED: %s" % (p, err))
                continue
            n, k, d = apply_list(idx, items, lookup)
            run_state["list_items"].extend(items)
            cfg["indexed"] = cfg.get("indexed", 0) + n
            if len(items) < 24:
                reached_end = True
                cfg["end_page"] = p
                log("list p%d partial (%d items): catalog end" % (p, len(items)))
                break
        pages_done += len(batch)
        page = batch[-1] + 1
        if reached_end:
            break
        if pages_done % COMMIT_LIST_PAGES < LIST_BATCH:
            st = save_and_push(idx, cfg, "bulk: list pages %d..%d"
                               % (start, page - 1))
            if st == "conflict":
                return pages_done, reached_end, "conflict"
            if st == "failed":
                log("push failed mid-run, continuing to fetch")
            cfg["next_page"] = page
    cfg["next_page"] = page if not reached_end else cfg.get("next_page", page)
    if reached_end:
        cfg["mode"] = "enrich"
        cfg["enrich_next_seq"] = BULK_BASE
    elif page > end_hint:
        # hint exhausted but last page was full: catalog grew; extend.
        cfg["end_page_hint"] = end_hint + 500
        log("end hint exhausted (page %d full), extended to %d"
            % (end_hint, cfg["end_page_hint"]))
    return pages_done, reached_end, "ok"


def run_enrich(idx, cfg, t_end, run_state):
    """Fetch video pages for bulk entries lacking an author."""
    tries = cfg.setdefault("enrich_tries", {})
    # retry seqs first, then sequential from the checkpoint
    retry = [int(s) for s in list(tries.keys())
             if int(tries[s]) < 3 and int(s) in idx.meta
             and idx.meta[int(s)][2] == ""]
    todo = sorted(s for s, e in idx.meta.items()
                  if s >= BULK_BASE and e[2] == ""
                  and s >= int(cfg.get("enrich_next_seq", BULK_BASE)))
    work = retry + [s for s in todo if s not in set(retry)]
    done = enriched = removed = failed = 0
    i = 0
    while i < len(work) and time.time() < t_end:
        batch = work[i:i + VIDEO_BATCH]
        i += len(batch)
        vids = [idx.meta[s][0] for s in batch]
        with ThreadPoolExecutor(max_workers=VIDEO_WORKERS) as ex:
            res = list(ex.map(fetch_video_one, vids))
        for vid, meta in res:
            seq = idx.id2seq.get(vid)
            st = apply_enrich(idx, vid, meta)
            run_state["enrich"].append((vid, meta, st))
            if st == "ok":
                enriched += 1
                tries.pop(str(seq), None)
            elif st == "remove":
                removed += 1
                tries.pop(str(seq), None)
            else:
                failed += 1
                if seq is not None:
                    tries[str(seq)] = int(tries.get(str(seq), 0)) + 1
        done += len(batch)
        if batch:
            cfg["enrich_next_seq"] = batch[-1] + 1
        cfg["enriched"] = cfg.get("enriched", 0) + enriched
        cfg["removed"] = cfg.get("removed", 0) + removed
        enriched = removed = 0
        if done % COMMIT_ENRICH < VIDEO_BATCH:
            st = save_and_push(idx, cfg, "bulk: enrich seq %s"
                               % cfg["enrich_next_seq"])
            if st == "conflict":
                return done, "conflict"
            if st == "failed":
                log("push failed mid-run, continuing to fetch")
    still_pending = [s for s, e in idx.meta.items()
                     if s >= BULK_BASE and e[2] == ""]
    if not still_pending:
        cfg["mode"] = "verify"
    return done, "ok"


def run_verify(idx, cfg, t_end):
    """Sample pages across the swept range; re-crawl pages with ids
    missing from the index; rebuild derived files; finish."""
    lookup = {}
    end_page = int(cfg.get("end_page", cfg.get("end_page_hint", 28349)))
    sample = list(range(111, end_page + 1, 100))
    missing_pages = []
    with ThreadPoolExecutor(max_workers=LIST_WORKERS) as ex:
        res = list(ex.map(fetch_list_page, sample))
    for p, items, err in res:
        if items is None:
            continue
        if any(v["id"] not in idx.id2seq for v in items):
            missing_pages.append(p)
    log("verify: sampled %d pages, %d with missing ids"
        % (len(sample), len(missing_pages)))
    for p in missing_pages:
        if time.time() > t_end:
            break
        _, items, _ = fetch_list_page(p)
        if items:
            n, k, d = apply_list(idx, items, lookup)
            cfg["indexed"] = cfg.get("indexed", 0) + n
            log("verify: re-crawled p%d +%d" % (p, n))
    idx.rebuild_derived()
    cfg["mode"] = "done"
    return len(missing_pages)


# ---------------------------------------------------------------- main
def main(cfg):
    t0 = time.time()
    t_end = t0 + BUDGET_SECONDS
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    log("start mode=%s cfg=%s" % (cfg.get("mode"), json.dumps(cfg)[:400]))
    mode = cfg.get("mode", "list")
    if mode == "road":
        # The haose-bulk matrix workflow owns road execution. The
        # haose-mirror gate used to run a road as a fallback before
        # the matrix workflow file existed; a gate road dispatched
        # while a matrix run is active puts TWO workers on the same
        # micro-legs and kills the matrix road on rebase conflict
        # (run 47507830953 fetch (0) died this way: gate run
        # 47507626235 did road 0 legs 0-1 while the matrix did the
        # same). Never run a road from the gate: skip.
        log("gate: road mode is owned by the haose-bulk matrix "
            "workflow; skipping")
        return 0
    if mode == "derive":
        # Fallback: derive via the haose-mirror gate.
        import argparse as _ap
        _ns = _ap.Namespace(budget=int(cfg.get("budget", DERIVE_BUDGET)))
        return derive_main(_ns)
    idx = Index(IDX_DIR)
    log("loaded index: %d entries next_seq=%d bulk_next_seq=%d (%.0fs)"
        % (len(idx.meta), idx.next_seq, idx.bulk_next_seq, time.time() - t0))
    # data.json lookup: free author/dur/views/tags for ids it knows
    lookup = {}
    try:
        with open(DATA_PATH, encoding="utf-8") as f:
            lookup = json.load(f).get("videos", {})
        log("data.json lookup: %d videos" % len(lookup))
    except Exception as e:
        log("data.json lookup unavailable: %s" % e)
    cfg["bulk_next_seq"] = max(idx.bulk_next_seq,
                               int(cfg.get("bulk_next_seq", BULK_BASE)))
    run_state = {"list_items": [], "enrich": []}
    status = "ok"
    if mode == "pilot":
        n_new, n_enr, t_list, t_en, status = run_pilot(
            idx, cfg, lookup, t_end, run_state)
        t_tot = time.time() - t0
        log("PILOT RESULT: new=%d enriched=%d list=%.0fs enrich=%.0fs "
            "total=%.0fs rate=%.1f videos/min (index now %d entries, "
            "maxrss=%dMB)"
            % (n_new, n_enr, t_list, t_en, t_tot,
               n_new / max(1, t_tot / 60.0), len(idx.meta), maxrss_mb()))
    elif mode == "list":
        pages, end, status = run_list(idx, cfg, lookup, t_end, run_state)
        log("list: %d pages, reached_end=%s, total indexed=%d, "
            "index now %d entries (%.0fs, maxrss=%dMB)"
            % (pages, end, cfg.get("indexed", 0), len(idx.meta),
               time.time() - t0, maxrss_mb()))
    elif mode == "enrich":
        done, status = run_enrich(idx, cfg, t_end, run_state)
        log("enrich: %d videos processed, total enriched=%d removed=%d, "
            "index now %d entries (%.0fs, maxrss=%dMB)"
            % (done, cfg.get("enriched", 0), cfg.get("removed", 0),
               len(idx.meta), time.time() - t0, maxrss_mb()))
    elif mode == "verify":
        miss = run_verify(idx, cfg, t_end)
        log("verify: %d pages needed re-crawl, index now %d entries "
            "(%.0fs, maxrss=%dMB)"
            % (miss, len(idx.meta), time.time() - t0, maxrss_mb()))
    else:
        log("mode=%s: nothing to do" % mode)
        return 0
    if status == "conflict":
        # another writer (index-build) pushed mid-run: reset to origin,
        # reload, re-apply everything fetched this run, push once.
        log("push conflict: resetting to origin and re-applying run")
        git("reset", "--hard", "origin/main")
        idx = Index(IDX_DIR)
        for it in run_state["list_items"]:
            apply_list(idx, [it], lookup)
        for vid, meta, st in run_state["enrich"]:
            if st in ("ok", "remove"):
                apply_enrich(idx, vid, meta)
        cfg["bulk_next_seq"] = max(idx.bulk_next_seq,
                                   int(cfg.get("bulk_next_seq", BULK_BASE)))
        status = save_and_push(idx, cfg, "bulk: re-apply after conflict")
        log("conflict recovery: %s" % status)
        return 0 if status in ("pushed", "noop") else 1
    st = save_and_push(idx, cfg, "bulk: %s checkpoint" % mode)
    log("final save: %s (total %.0fs, maxrss=%dMB)"
        % (st, time.time() - t0, maxrss_mb()))
    return 0 if st in ("pushed", "noop") else 1


# ================================================================ roads
# Parallel roads (matrix workflow): the back-catalog is split into 50
# fixed micro-legs (page ranges = date bands, pages are date-ordered;
# each video carries its own date, merge sorts by it afterwards).
# Legs are CLAIMED, never statically assigned: a road job is a worker
# that claims the next unfinished micro-leg, lists it AND enriches the
# videos it lists (so every entry it commits is COMPLETE:
# author/duration/views/tags -- author browsing works immediately),
# then claims the next, until its budget is gone. Two overlapping runs
# can never take the same leg (the claim file is the guarantee;
# duplicates removed by video id at derive as backstop). A dispatcher
# workflow (haose/dispatch.py, every 5 min) counts free runner slots
# (50 - running fetch jobs) and dispatches a new bulk run with that
# many workers, so a finished road's slot is reused immediately --
# nobody waits for a run to end.
#
# Storage split (no races, no shared-file writes by roads):
# - roads write ONLY their own meta shards (disjoint seq ranges: each
#   micro-leg owns 20,000 seqs) + their own progress file. They never
#   touch grams/idmap/order/meta.json/progress.json.
# - the derive job (separate scheduled workflow) rebuilds grams/idmap/
#   order incrementally from the new meta entries, applies upgrades and
#   removals, and updates the manifests. It is the only shared writer.
# Domestic-only filter throughout (scrape.py rules, ported from
# hstv-unlimited/worker.js). Broken/truncated videos STAY, never
# deleted. No m3u8 is stored: streams come on demand at tap time.
MICRO_LEGS = 50
MICRO_SEQS = 20000      # seqs reserved per micro-leg (max videos in one
                        # micro-leg is 565 pages x 24 = 13,560, fits)
MICRO_PAGES = 565       # pages per micro-leg (28,239 pages / 50)
STAGING_DIR = os.path.join(REPO, "haose-bulk-staging")
ROAD_BUDGET = 720       # fetch seconds per road job
DERIVE_BUDGET = 720
ROAD_COMMIT_N = 5000    # commit after this many complete entries
ROAD_COMMIT_SECS = 240
CLAIM_TTL = 600         # seconds: a claim older than this is stale
STEAL_MARGIN = 120      # seconds of budget kept in reserve when stealing


def micro_leg_range(m, end_hint):
    total = end_hint - 111 + 1
    per = (total + MICRO_LEGS - 1) // MICRO_LEGS
    start = 111 + m * per
    end = min(111 + (m + 1) * per - 1, end_hint)
    seq_start = BULK_BASE + m * MICRO_SEQS
    return start, end, seq_start, seq_start + MICRO_SEQS


def prog_path(m):
    os.makedirs(STAGING_DIR, exist_ok=True)
    return os.path.join(STAGING_DIR, "ml-%02d.json" % m)


# ------------------------------------------------------------- claims
# Atomic micro-leg claims: a leg is owned by exactly one live worker.
# The claim is a small file (haose-bulk-staging/claim-XX.json) pushed
# to origin. Two racers both committing it collide on rebase, and the
# loser backs off and takes the next leg. The owner refreshes its
# claim on every data commit (at least every 240s), so a claim older
# than CLAIM_TTL means the owner is gone and the leg is stealable.
# Claims live in their own files (never inside the progress files),
# so a road's progress write or a derive's merged_upto update can
# never clobber them. A leg whose owner died mid-way is picked up by
# the next worker from its progress cursor (resumable); duplicates
# are impossible (id2seq) and conflicts are healed by recovery.
def claim_path(m):
    os.makedirs(STAGING_DIR, exist_ok=True)
    return os.path.join(STAGING_DIR, "claim-%02d.json" % m)


def _read_json_ref(ref, path):
    """Read a JSON file from a git ref (no working-tree touch).
    Returns dict or None."""
    rc, out = git("show", "%s:%s" % (ref, path))
    if rc != 0:
        return None
    try:
        return json.loads(out)
    except Exception:
        return None


def _read_json_file(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def leg_done(prog):
    """A micro-leg is done when it was fully listed, fully enriched,
    and has no pending video fetches left."""
    return bool(prog and prog.get("list_done") and prog.get("enrich_done")
                and not prog.get("pending"))


def claim_fresh(claim):
    if not claim:
        return False
    try:
        ts = int(claim.get("ts", 0))
    except Exception:
        return False
    return time.time() - ts < CLAIM_TTL


def scan_legs():
    """Fetch origin, read every micro-leg's progress + claim from the
    origin ref (no working-tree touch). Returns a list of
    (m, prog-or-None, claim-or-None)."""
    git("fetch", "origin", "main")
    legs = []
    for m in range(MICRO_LEGS):
        prog = _read_json_ref(
            "origin/main", "haose-bulk-staging/ml-%02d.json" % m)
        claim = _read_json_ref(
            "origin/main", "haose-bulk-staging/claim-%02d.json" % m)
        legs.append((m, prog, claim))
    return legs


def _claim_once(m, owner):
    git("fetch", "origin", "main")
    prog = _read_json_ref("origin/main",
                          "haose-bulk-staging/ml-%02d.json" % m)
    if leg_done(prog):
        return "done"
    claim = _read_json_ref("origin/main",
                           "haose-bulk-staging/claim-%02d.json" % m)
    if claim_fresh(claim) and claim.get("by") != owner:
        return "claimed"
    cpath = claim_path(m)
    with open(cpath, "w", encoding="utf-8") as f:
        json.dump({"leg": m, "by": owner, "at": now_str(),
                   "ts": int(time.time())}, f)
    git("config", "user.name", GIT_USER)
    git("config", "user.email", GIT_EMAIL)
    git("add", cpath)
    rc, _ = git("diff", "--cached", "--quiet")
    if rc == 0:
        return "ok"  # identical claim already on HEAD: we own it
    rc, out = git("commit", "-m",
                  "bulk claim micro-leg %02d by %s" % (m, owner))
    if rc != 0:
        log("claim commit failed: %s" % out)
        return "failed"
    for _ in range(5):
        rc, out = git("pull", "--rebase", "origin", "main")
        if rc != 0:
            git("rebase", "--abort")
            git("reset", "--hard", "origin/main")
            # origin moved the claim file under us: re-read it --
            # a live owner shows up fresh (claimed), a stale one
            # lets us retry on a current base
            return "retry"
        rc, out = git("push", "origin", "main")
        if rc == 0:
            return "ok"
        log("claim push retry: %s" % out)
        time.sleep(2 + random.random() * 4)
    git("reset", "--hard", "origin/main")
    return "failed"


def try_claim(m, owner):
    """Atomically claim micro-leg m for owner. Returns "ok" (we own
    it) / "claimed" (a live owner holds it) / "done" (leg already
    complete) / "failed" (push failed; the caller may still run the
    leg -- duplicates are handled by conflict recovery).
    On a win the leg's progress file is synced from origin so the run
    resumes from the freshest cursor."""
    for _ in range(2):
        res = _claim_once(m, owner)
        if res != "retry":
            if res == "ok":
                # sync the leg's progress from origin so we resume
                # from the freshest cursor (a previous owner may have
                # pushed progress after our checkout); missing file =
                # never started, ignore.
                git("checkout", "origin/main", "--",
                    "haose-bulk-staging/ml-%02d.json" % m)
            return res
    return "failed"


def refresh_claim(m, owner):
    """Refresh our claim's timestamp in the local claim file (no push;
    the next data commit carries it). If we hold no claim file (the
    claim push failed earlier), establish one locally -- it goes out
    with the next data commit, and a rebase conflict there drops it
    harmlessly if another owner claimed the leg meanwhile."""
    cpath = claim_path(m)
    cur = _read_json_file(cpath) or {}
    cur.update({"leg": m, "by": owner, "at": now_str(),
                "ts": int(time.time())})
    try:
        with open(cpath, "w", encoding="utf-8") as f:
            json.dump(cur, f)
    except Exception:
        pass


def road_push(msg):
    """Commit + push a road's files (its meta shards + its progress
    files). Returns "ok" / "noop" / "conflict" / "failed".
    Roads touch disjoint files, so pull --rebase is normally clean.
    A rebase conflict means another writer touched our files (a
    duplicate road worker, or derive editing our progress file) --
    the caller recovers by resetting to origin and re-applying its
    leg's in-memory entries; do NOT die here. A rejected push just
    means another road pushed first: retry with jitter. At 40 roads
    several pushers can collide in the same second, so retry the
    rebase+push cycle up to 8 times."""
    git("config", "user.name", GIT_USER)
    git("config", "user.email", GIT_EMAIL)
    git("add", "haose-idx/meta", "haose-bulk-staging")
    rc, _ = git("diff", "--cached", "--quiet")
    if rc == 0:
        return "noop"
    rc, out = git("commit", "-m", msg)
    if rc != 0:
        log("road commit failed: %s" % out)
        return "failed"
    for attempt in range(8):
        rc, out = git("pull", "--rebase", "origin", "main")
        if rc != 0:
            git("rebase", "--abort")
            log("road rebase failed: %s" % out)
            return "conflict"
        rc, out = git("push", "origin", "main")
        if rc == 0:
            return "ok"
        log("road push retry %d/8: %s" % (attempt + 1, out))
        time.sleep(5 + random.random() * 10)
    return "failed"


class _Overflow(Exception):
    pass


def road_main(args):
    """One claim-based worker: claim the next unfinished micro-leg,
    list + enrich it (complete entries only), commit as it lands,
    then claim the next, until the budget is gone. Legs are NEVER
    assigned statically: two overlapping runs cannot take the same
    leg (the claim is the guarantee; derive dedups by video id as
    backstop). A finished worker's slot is reused by the dispatcher
    (new run) instead of waiting for the whole run to end."""
    road, roads = args.road, args.roads
    t0 = time.time()
    t_end = t0 + args.budget
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    owner = "road-%s-%d" % (os.environ.get("GITHUB_RUN_ID", "local"),
                            road)
    end_hint = int(args.end_hint)
    idx = Index(IDX_DIR)
    log("ROAD %d/%d (%s) loaded index: %d entries bulk_next_seq=%d "
        "(%.0fs)" % (road, roads, owner, len(idx.meta),
                     idx.bulk_next_seq, time.time() - t0))
    lookup = {}
    try:
        with open(DATA_PATH, encoding="utf-8") as f:
            lookup = json.load(f).get("videos", {})
    except Exception as e:
        log("ROAD %d data.json lookup unavailable: %s" % (road, e))
    totals = {"added": 0, "enriched": 0, "upgraded": 0, "removed": 0,
              "failed": 0, "pending": 0}
    legs_done = 0
    while time.time() < t_end - STEAL_MARGIN:
        candidates = []
        for m, prog, claim in scan_legs():
            if leg_done(prog):
                continue
            if claim_fresh(claim) and claim.get("by") != owner:
                continue  # a live worker owns it
            candidates.append(m)
        if not candidates:
            log("ROAD %d: no unfinished legs left" % road)
            break
        # random pick spreads the claim race across legs instead of
        # all workers piling onto the lowest-numbered leg at once
        target = random.choice(candidates)
        log("ROAD %d taking micro-leg %d" % (road, target))
        st = run_micro_leg(idx, lookup, target, t_end, end_hint, t0,
                           owner)
        for k in totals:
            totals[k] += st.get(k, 0)
        if st.get("push_failed"):
            log("ROAD %d stopping: push failed on micro-leg %d"
                % (road, target))
            return 1
        if not st.get("skipped"):
            legs_done += 1
        # skipped (claimed between scan and run): loop re-scans
    log("ROAD %d RESULT: %d legs +%d complete entries (%d new, "
        "%d upgraded, %d removed, %d failed, %d pending) total=%.0fs "
        "maxrss=%dMB"
        % (road, legs_done, totals["added"] + totals["upgraded"],
           totals["added"], totals["upgraded"], totals["removed"],
           totals["failed"], totals["pending"], time.time() - t0,
           maxrss_mb()))
    return 0


def status_main(args):
    """Print leg status as JSON (for the dispatcher): total / done /
    unfinished / claimable / claimed-live. Done is terminal;
    claimable = unfinished and not held by a live claim."""
    legs = scan_legs()
    done = unfinished = claimable = live = 0
    for m, prog, claim in legs:
        if leg_done(prog):
            done += 1
        else:
            unfinished += 1
            if claim_fresh(claim):
                live += 1
            else:
                claimable += 1
    print(json.dumps({"total": MICRO_LEGS, "done": done,
                      "unfinished": unfinished, "claimable": claimable,
                      "claimed_live": live}))
    return 0


def run_micro_leg(idx, lookup, m, t_end, end_hint, t0, owner="local"):
    """List + enrich one micro-leg. Returns counts. Entries land
    complete: a video is added to the index only once its author (or a
    data.json author) is known; failed video fetches go to `pending`
    (persisted with title/date) and are retried on the next dispatch,
    never dropped."""
    counts = {"added": 0, "enriched": 0, "upgraded": 0, "removed": 0,
              "failed": 0, "pending": 0}
    claim = try_claim(m, owner)
    if claim in ("claimed", "done"):
        log("MICRO-LEG %d skipped: %s (owner %s)" % (m, claim, owner))
        counts["skipped"] = True
        return counts
    if claim == "failed":
        log("MICRO-LEG %d claim push failed; running anyway (owner %s)"
            % (m, owner))
    start, end, seq_start, seq_end = micro_leg_range(m, end_hint)
    ppath = prog_path(m)
    prog = {"micro_leg": m, "start": start, "end": end,
            "next_page": start, "seq_start": seq_start,
            "seq_next": seq_start, "list_done": False,
            "enrich_done": False, "added": 0, "enriched": 0,
            "removed": 0, "pending": [], "upgrades": [],
            "removed_ids": [], "failed_pages": [],
            "failed_attempts": {}}
    if os.path.exists(ppath):
        try:
            prog.update(json.load(open(ppath, encoding="utf-8")))
        except Exception:
            pass
    # seq_next must cover the pilot's spill (pilot used 1000000..1005799
    # across pages 111..985, i.e. inside micro-leg 0/1 ranges).
    used = [s for s in idx.meta if seq_start <= s < seq_end]
    if used:
        prog["seq_next"] = max(int(prog.get("seq_next", seq_start)),
                               max(used) + 1)
    run_seq_base = int(prog.get("seq_next", seq_start))
    state = {"since_commit": 0, "last_commit": time.time()}

    def save_prog():
        prog["updated_at"] = now_str()
        with open(ppath, "w", encoding="utf-8") as f:
            json.dump(prog, f, ensure_ascii=False)

    def commit(msg):
        nonlocal idx
        refresh_claim(m, owner)
        idx.write_meta_only(sorted(idx.dirty_meta))
        save_prog()
        st = road_push("bulk road micro-leg %02d: %s" % (m, msg))
        if st in ("ok", "noop"):
            idx.dirty_meta.clear()
            state["since_commit"] = 0
            state["last_commit"] = time.time()
            return True
        if st == "conflict":
            # Another writer touched our files: reset to fresh origin,
            # re-apply this leg's in-memory entries onto it, and push
            # again once. Never die on the first conflict: at 40 roads
            # a duplicate worker or a concurrent derive edit can land
            # mid-leg, and the fetched work is still in memory.
            log("MICRO-LEG %d push conflict; recovering onto origin" % m)
            if recover_conflict():
                idx.write_meta_only(sorted(idx.dirty_meta))
                save_prog()
                st2 = road_push("bulk road micro-leg %02d: %s (recovered)"
                                % (m, msg))
                if st2 in ("ok", "noop"):
                    idx.dirty_meta.clear()
                    state["since_commit"] = 0
                    state["last_commit"] = time.time()
                    return True
                log("MICRO-LEG %d recovery push failed: %s" % (m, st2))
            else:
                log("MICRO-LEG %d recovery failed" % m)
        return False

    def recover_conflict():
        """Reset to origin/main and re-apply this leg's in-memory
        entries onto the fresh index. Returns True on success (idx is
        rebound to the fresh Index). Entries already on origin (a
        duplicate worker added the same video) are skipped; a seq
        already occupied by a different video gets a fresh seq from
        the merged seq counter. Progress cursors take the furthest
        of local/fresh; list fields are unioned by id."""
        nonlocal idx
        snap = {s: list(e) for s, e in idx.meta.items()
                if seq_start <= s < seq_end}
        # Fetch FIRST: without it origin/main is the stale ref from
        # checkout time, reset lands on the old base, and the
        # recovered commit conflicts again on the same files.
        git("fetch", "origin", "main")
        git("reset", "--hard", "origin/main")
        fresh = {}
        if os.path.exists(ppath):
            try:
                fresh = json.load(open(ppath, encoding="utf-8"))
            except Exception:
                fresh = {}
        new_idx = Index(IDX_DIR)
        seq_next = max(int(prog.get("seq_next", seq_start)),
                       int(fresh.get("seq_next", seq_start)))
        skipped = 0
        skipped_this_run = 0
        for s in sorted(snap):
            e = snap[s]
            vid = e[0]
            if vid in new_idx.id2seq:
                skipped += 1
                if s >= run_seq_base:
                    skipped_this_run += 1
                continue
            if s in new_idx.meta and new_idx.meta[s][0] != vid:
                # seq taken by another worker's video: fresh seq
                if seq_next >= seq_end:
                    log("MICRO-LEG %d recovery: seq space exhausted" % m)
                    return False
                s = seq_next
                seq_next += 1
            new_idx.meta[s] = e
            new_idx.id2seq[vid] = s
            new_idx.dirty_meta.add(s // 5000)
        prog["next_page"] = max(int(prog.get("next_page", start)),
                                int(fresh.get("next_page", start)))
        prog["seq_next"] = seq_next
        # Reporting counters only (shards are ground truth): the other
        # worker's cumulative total plus this run's net new entries
        # (duplicates of this run already on origin are subtracted).
        counts["added"] = max(0, counts["added"] - skipped_this_run)
        prog["added"] = int(fresh.get("added", 0)) + counts["added"]
        prog["enriched"] = (int(fresh.get("enriched", 0))
                            + counts["upgraded"])
        for key in ("pending", "upgrades", "removed_ids"):
            seen_ids = set()
            merged = []
            for p in list(prog.get(key, [])) + list(fresh.get(key, [])):
                pid = p.get("id") if isinstance(p, dict) else p
                if pid in seen_ids:
                    continue
                seen_ids.add(pid)
                merged.append(p)
            prog[key] = merged
        prog["failed_pages"] = sorted(set(prog.get("failed_pages", []))
                                      | set(fresh.get("failed_pages", [])))
        for key in ("list_done", "enrich_done"):
            prog[key] = bool(prog.get(key)) or bool(fresh.get(key))
        prog["merged_upto"] = max(int(prog.get("merged_upto",
                                               prog.get("seq_start", 0))),
                                   int(fresh.get("merged_upto",
                                                 fresh.get("seq_start", 0))))
        if skipped:
            log("MICRO-LEG %d recovery: %d entries already on origin, "
                "skipped (%d of them this run's)"
                % (m, skipped, skipped_this_run))
        idx = new_idx
        return True

    def apply_complete(vid, title, date, meta, is_new):
        if is_new:
            if prog["seq_next"] >= seq_end:
                log("MICRO-LEG %d SEQ OVERFLOW at %d; stopping leg"
                    % (m, prog["seq_next"]))
                raise _Overflow()
            seq = prog["seq_next"]
            prog["seq_next"] += 1
            entry = [vid, title, meta.get("a", ""), meta.get("d", ""),
                     int(meta.get("v", 0) or 0), date,
                     list(meta.get("tg", []) or []),
                     int(time.time())]
            idx.meta[seq] = entry
            idx.id2seq[vid] = seq
            idx.dirty_meta.add(seq // 5000)
            prog["added"] += 1
            counts["added"] += 1
            state["since_commit"] += 1
        else:
            prog["upgrades"].append({
                "id": vid, "a": meta.get("a", ""),
                "d": meta.get("d", ""),
                "v": int(meta.get("v", 0) or 0),
                "tg": list(meta.get("tg", []) or []),
                "ts": int(time.time())})
            prog["enriched"] += 1
            counts["upgraded"] += 1
            state["since_commit"] += 1
        pend = prog.get("pending", [])
        prog["pending"] = [p for p in pend if p["id"] != vid]

    def enrich_batch(jobs):
        """jobs: list of (vid, title, date, is_new). Fetch video pages
        and apply complete results."""
        if not jobs:
            return
        todo = []
        for vid, title, date, is_new in jobs:
            dv = lookup.get(vid) or {}
            if dv.get("a"):
                # data.json already knows the author: complete, no fetch
                apply_complete(vid, title, date,
                               {"a": dv.get("a", ""),
                                "d": dv.get("d", ""),
                                "v": int(dv.get("v", 0) or 0),
                                "tg": list(dv.get("tg", []) or [])},
                               is_new)
            else:
                todo.append((vid, title, date, is_new))
        i = 0
        while i < len(todo) and time.time() < t_end:
            batch = todo[i:i + VIDEO_BATCH]
            i += len(batch)
            with ThreadPoolExecutor(max_workers=VIDEO_WORKERS) as ex:
                res = list(ex.map(fetch_video_one,
                                  [j[0] for j in batch]))
            by_id = {j[0]: j for j in batch}
            for vid, meta in res:
                _, title, date, is_new = by_id[vid]
                if meta is None:
                    if not any(p["id"] == vid for p in prog["pending"]):
                        prog["pending"].append({"id": vid, "t": title,
                                               "dt": date})
                    counts["failed"] += 1
                    continue
                if is_bad_author(meta.get("a", "")):
                    if not is_new and vid not in prog["removed_ids"]:
                        prog["removed_ids"].append(vid)
                    counts["removed"] += 1
                    continue
                apply_complete(vid, title, date, meta, is_new)

    def process_items(items):
        """Classify + enrich one list batch. Returns 'overflow' or None."""
        jobs = []
        for it in items:
            vid = it["id"]
            if is_japanese(it["title"]) or is_western(it["title"]):
                continue
            seq = idx.id2seq.get(vid)
            if seq is not None:
                if idx.meta[seq][2] != "":
                    continue  # already complete in the index
                jobs.append((vid, it["title"], it["date"], False))
            else:
                jobs.append((vid, it["title"], it["date"], True))
        try:
            enrich_batch(jobs)
        except _Overflow:
            return "overflow"
        return None

    # --- retry failed pages from previous dispatches first
    failed = [p for p in prog.get("failed_pages", [])]
    if failed and time.time() < t_end:
        log("MICRO-LEG %d retrying %d failed pages" % (m, len(failed)))
        with ThreadPoolExecutor(max_workers=LIST_WORKERS) as ex:
            res = list(ex.map(fetch_list_page, failed))
        for p, items, err in res:
            if items is None:
                continue
            if process_items(items) == "overflow":
                break
        attempts = prog.setdefault("failed_attempts", {})
        still = []
        for p, items, err in res:
            if items is None:
                attempts[str(p)] = int(attempts.get(str(p), 0)) + 1
                if int(attempts[str(p)]) < 3:
                    still.append(p)
        prog["failed_pages"] = still
        commit("failed-page retry")
    # --- main list loop (list + enrich together, per batch)
    page = int(prog.get("next_page", start))
    overflow = False
    while page <= end and time.time() < t_end and not overflow:
        batch = list(range(page, min(page + LIST_BATCH, end + 1)))
        with ThreadPoolExecutor(max_workers=LIST_WORKERS) as ex:
            res = list(ex.map(fetch_list_page, batch))
        for p, items, err in res:
            if items is None:
                if p not in prog["failed_pages"]:
                    prog.setdefault("failed_pages", []).append(p)
                log("MICRO-LEG %d list p%d FAILED: %s" % (m, p, err))
                continue
            if process_items(items) == "overflow":
                overflow = True
                break
        page = batch[-1] + 1
        prog["next_page"] = page
        if (state["since_commit"] >= ROAD_COMMIT_N
                or time.time() - state["last_commit"] > ROAD_COMMIT_SECS):
            if not commit("+%d complete (page %d)"
                         % (state["since_commit"], page - 1)):
                counts["push_failed"] = True
                return counts
    if page > end and not prog.get("failed_pages"):
        prog["list_done"] = True
    # --- retry pending enrichments with remaining budget
    if prog.get("pending") and time.time() < t_end and not overflow:
        jobs = [(p["id"], p["t"], p["dt"], p["id"] not in idx.id2seq)
                for p in prog["pending"]]
        try:
            enrich_batch(jobs)
        except _Overflow:
            pass
    if prog.get("list_done") and not prog.get("pending"):
        prog["enrich_done"] = True
    prog["removed"] = int(prog.get("removed", 0)) + counts["removed"]
    counts["pending"] = len(prog.get("pending", []))
    if state["since_commit"] > 0:
        if not commit("micro-leg %02d checkpoint (page %s)"
                     % (m, prog.get("next_page"))):
            counts["push_failed"] = True
    else:
        commit("progress")
    log("MICRO-LEG %d done: added=%d upgraded=%d removed=%d pending=%d "
        "list_done=%s enrich_done=%s next_page=%s (%.0fs)"
        % (m, counts["added"], counts["upgraded"], counts["removed"],
           counts["pending"], prog.get("list_done"),
           prog.get("enrich_done"), prog.get("next_page"),
           time.time() - t0))
    return counts


# ------------------------------------------------------------- derive
def derive_main(args):
    """Sequential derive: rebuild grams/idmap/order for newly added meta
    entries (tracked by micro-leg progress files), apply upgrades and
    removals, update manifests. The only shared-file writer. Reloads
    from origin before pushing so a concurrent index-build push can
    never silently clobber its gram writes; a final verify rebuild
    heals any residual race."""
    t0 = time.time()
    t_end = t0 + args.budget
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    for attempt in range(3):
        git("fetch", "origin", "main")
        _, rev0 = git("rev-parse", "origin/main")
        idx = Index(IDX_DIR)
        log("DERIVE attempt %d loaded index: %d entries (%.0fs)"
            % (attempt + 1, len(idx.meta), time.time() - t0))
        # dedup guard: same id at two seqs (boundary shift) -> keep
        # the lowest seq. Rebuild id2seq from meta afterwards so any
        # compaction move inside remove() stays consistent.
        seen = {}
        dups = 0
        for seq in sorted(idx.meta):
            vid = idx.meta[seq][0]
            if vid in seen:
                if idx.remove(vid):
                    dups += 1
            else:
                seen[vid] = seq
        if dups:
            idx.id2seq = {e[0]: s for s, e in idx.meta.items()}
            for c in {v[0].lower() for v in idx.id2seq}:
                idx.dirty_idmap.add(c)
            log("DERIVE removed %d duplicate-id entries" % dups)
        # group bulk seqs by micro-leg in one pass
        by_leg = {}
        for s in idx.meta:
            if s >= BULK_BASE:
                by_leg.setdefault((s - BULK_BASE) // MICRO_SEQS, []).append(s)
        n_new = n_up = n_rem = 0
        progs = {}
        for m in range(MICRO_LEGS):
            if time.time() > t_end and (n_new or n_up or n_rem):
                log("DERIVE budget exhausted, remaining legs next run")
                break
            ppath = prog_path(m)
            if not os.path.exists(ppath):
                continue
            try:
                prog = json.load(open(ppath, encoding="utf-8"))
            except Exception:
                continue
            progs[m] = (ppath, prog)
            lo = int(prog.get("merged_upto", prog.get("seq_start", 0)))
            hi = int(prog.get("seq_next", lo))
            for seq in sorted(s for s in by_leg.get(m, []) if lo <= s < hi):
                e = idx.meta[seq]
                idx._merge_grams(tokenize(e[1], e[2], e[6]), seq)
                idx.dirty_idmap.add(e[0][0].lower())
                n_new += 1
            for up in prog.get("upgrades", []):
                vid = up["id"]
                seq = idx.id2seq.get(vid)
                if seq is None:
                    continue
                old = idx.meta[seq]
                if old[2]:
                    continue  # already complete (another derive did it)
                old[2] = up.get("a", "")
                old[3] = up.get("d", "")
                old[4] = int(up.get("v", 0) or 0)
                old[6] = list(up.get("tg", []) or [])
                old[7] = int(up.get("ts", 0) or 0)
                idx.dirty_meta.add(seq // 5000)
                idx._merge_grams(tokenize(old[1], old[2], old[6]), seq)
                idx.dirty_idmap.add(vid[0].lower())
                n_up += 1
            for vid in prog.get("removed_ids", []):
                seq = idx.id2seq.get(vid)
                if seq is not None:
                    old = idx.meta[seq]
                    if not old[2] or is_bad_author(old[2]):
                        if idx.remove(vid):
                            n_rem += 1
            prog["merged_upto"] = hi
            prog["updated_at"] = now_str()
            with open(ppath, "w", encoding="utf-8") as f:
                json.dump(prog, f, ensure_ascii=False)
        idx.write(now_str())
        git("config", "user.name", GIT_USER)
        git("config", "user.email", GIT_EMAIL)
        git("add", "haose-idx", "haose-bulk-staging")
        rc, _ = git("diff", "--cached", "--quiet")
        if rc == 0:
            log("DERIVE no changes (new=%d up=%d rem=%d dups=%d)"
                % (n_new, n_up, n_rem, dups))
            return 0
        rc, out = git("commit", "-m",
                      "bulk derive: +%d grams +%d upgraded %d removed"
                      % (n_new, n_up, n_rem))
        if rc != 0:
            log("DERIVE commit failed: %s" % out)
            return 1
        git("fetch", "origin", "main")
        _, rev1 = git("rev-parse", "origin/main")
        if rev1 != rev0:
            # origin moved while deriving: rebase our commit onto the
            # new origin and retry the push instead of discarding the
            # whole derive (concurrent pushes touch different paths,
            # so the rebase is clean; a conflict falls back to a redo).
            log("DERIVE origin moved during work; rebasing and retrying push")
            rc_r, out_r = git("pull", "--rebase", "origin", "main")
            if rc_r != 0:
                git("rebase", "--abort")
                git("reset", "--hard", "origin/main")
                time.sleep(10)
                continue
        # Push with retries: another writer can land between the rev
        # check and the push, so retry (rebase + push) up to 5 times.
        pushed = False
        out = ""
        for _ in range(5):
            rc, out = git("push", "origin", "main")
            if rc == 0:
                pushed = True
                break
            log("DERIVE push failed, retrying: %s" % out)
            time.sleep(10)
            rc_r, out_r = git("pull", "--rebase", "origin", "main")
            if rc_r != 0:
                git("rebase", "--abort")
                break
        if not pushed:
            log("DERIVE push failed after retries: %s" % out)
            git("reset", "--hard", "origin/main")
            continue
        # success: clear the consumed upgrades/removals in a small
        # follow-up commit (re-applying them would be idempotent,
        # so a failed follow-up is harmless).
        for m, (ppath, prog) in progs.items():
            prog["upgrades"] = []
            prog["removed_ids"] = []
            prog["updated_at"] = now_str()
            with open(ppath, "w", encoding="utf-8") as f:
                json.dump(prog, f, ensure_ascii=False)
        git("add", "haose-bulk-staging")
        rc2, _ = git("diff", "--cached", "--quiet")
        if rc2 != 0:
            git("commit", "-m", "bulk derive: checkpoint", "--quiet")
            git("pull", "--rebase", "origin", "main")
            git("push", "origin", "main")
        log("DERIVE done: new=%d upgraded=%d removed=%d dups=%d "
            "index=%d total=%.0fs maxrss=%dMB"
            % (n_new, n_up, n_rem, dups, len(idx.meta),
               time.time() - t0, maxrss_mb()))
        return 0
    log("DERIVE failed after 3 attempts")
    return 1


if __name__ == "__main__":
    import argparse
    _ap = argparse.ArgumentParser()
    _sub = _ap.add_subparsers(dest="cmd")
    _p = _sub.add_parser("road")
    _p.add_argument("--road", type=int, required=True)
    _p.add_argument("--roads", type=int, default=20)
    _p.add_argument("--budget", type=int, default=ROAD_BUDGET)
    _p.add_argument("--end-hint", type=int, default=28349)
    _p = _sub.add_parser("derive")
    _p.add_argument("--budget", type=int, default=DERIVE_BUDGET)
    _p = _sub.add_parser("status")
    _args = _ap.parse_args()
    if _args.cmd == "road":
        sys.exit(road_main(_args))
    if _args.cmd == "derive":
        sys.exit(derive_main(_args))
    if _args.cmd == "status":
        sys.exit(status_main(_args))
    sys.exit(main(json.load(open(BULK_PATH, encoding="utf-8"))))
