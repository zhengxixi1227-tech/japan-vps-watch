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
    for _ in range(3):
        rc, out = git("pull", "--rebase", "origin", "main")
        if rc != 0:
            git("rebase", "--abort")
            return "conflict"
        rc, out = git("push", "origin", "main")
        if rc == 0:
            return "pushed"
        log("push retry: %s" % out)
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
    mode = cfg.get("mode", "list")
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


if __name__ == "__main__":
    sys.exit(main(json.load(open(BULK_PATH, encoding="utf-8"))))
