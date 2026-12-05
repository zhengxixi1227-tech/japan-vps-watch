#!/usr/bin/env python3
"""BULK-BACKFILL PROBE (temporary, 2026-12-05). Runs on the Actions runner
only, via the haose-mirror workflow, when haose/probe.json exists.
Answers, before the bulk backfill is designed:
  (a) total pages of /videos?type=new (end detection + deep-page latency)
  (b) whether list JSON-LD items carry author/duration/views
      (if yes, video-page fetches can be skipped for those fields)
  (c) list/video fetch rate at higher concurrency (20-40 list, 40-60 video)
Writes NOTHING to the repo; all results go to stdout (Actions log).
Stdlib only. Safe to delete after the probe.
"""
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from scrape import SITE, fetch, parse_list, fetch_video  # noqa: E402


def raw_list_json(html):
    m = re.search(
        r'<script type="application/ld\+json" id="json-ld-(?:video|search)-list">'
        r"([\s\S]*?)</script>", html)
    if not m:
        return None
    try:
        return json.loads(m.group(1))
    except Exception:
        return None


def timed_fetch_list(page, timeout=90):
    t0 = time.time()
    try:
        html = fetch(SITE + "/videos?page=%d&type=new" % page, timeout=timeout)
    except Exception as e:
        return {"page": page, "error": str(e)[:120], "secs": round(time.time() - t0, 1)}
    items = parse_list(html)
    return {"page": page, "n": len(items),
            "first_date": items[0]["date"] if items else "",
            "last_date": items[-1]["date"] if items else "",
            "secs": round(time.time() - t0, 1)}


def main(cfg):
    t0 = time.time()
    print("PROBE start cfg=%s" % json.dumps(cfg), flush=True)

    # --- P0: what fields does list JSON-LD actually carry?
    try:
        html = fetch(SITE + "/videos?page=1&type=new", timeout=30)
    except Exception as e:
        print("P0 list page 1 FAILED: %s" % e, flush=True)
        return 1
    data = raw_list_json(html)
    items = parse_list(html)
    print("P0 list page 1: %d items" % len(items), flush=True)
    if data:
        for g in data.get("@graph", []):
            if g.get("@type") == "ItemList":
                els = g.get("itemListElement", [])
                if els:
                    print("P0 first list item JSON keys: %s"
                          % sorted(els[0].get("item", {}).keys()), flush=True)
                    print("P0 first list item FULL: %s"
                          % json.dumps(els[0].get("item", {}),
                                      ensure_ascii=False)[:1500], flush=True)
                break
    # one video page: what does its JSON-LD carry that the list does not?
    if items:
        vid = items[0]["id"]
        try:
            vhtml = fetch(SITE + "/video/" + vid + "?server=hd1", timeout=30)
            vm = re.search(r'"author"\s*:\s*\{[^}]*"name"\s*:\s*"([^"]+)"', vhtml)
            dm = re.search(r'"duration"\s*:\s*"([^"]+)"', vhtml)
            cm = re.search(r'"contentUrl"\s*:\s*"([^"]+)"', vhtml)
            print("P0 video page %s: author=%s duration=%s contentUrl=%s"
                  % (vid, bool(vm), bool(dm), bool(cm)), flush=True)
        except Exception as e:
            print("P0 video page FAILED: %s" % e, flush=True)

    # --- P1: deep-page latency + end detection (concurrent, 6 workers)
    deep_pages = cfg.get("deep_pages",
                         [111, 500, 1000, 2000, 5000, 10000, 15000, 20000,
                          23000, 23300, 23500, 24000])
    with ThreadPoolExecutor(max_workers=6) as ex:
        deep = list(ex.map(lambda p: timed_fetch_list(p, timeout=90),
                           deep_pages))
    for r in deep:
        print("P1 deep: %s" % json.dumps(r, ensure_ascii=False), flush=True)
    ok = [r for r in deep if "n" in r]
    if ok:
        lat = sorted(r["secs"] for r in ok)
        print("P1 latency: min=%.1f median=%.1f max=%.1f (n=%d)"
              % (lat[0], lat[len(lat) // 2], lat[-1], len(lat)), flush=True)

    # --- P2: list-page rate at 20 then 40 workers (mid-depth pages)
    p2_ids = []
    for workers, pages in ((20, list(range(200, 250))),
                           (40, list(range(300, 350)))):
        t1 = time.time()
        with ThreadPoolExecutor(max_workers=workers) as ex:
            res = list(ex.map(lambda p: timed_fetch_list(p, timeout=60),
                              pages))
        dt = time.time() - t1
        good = [r for r in res if "n" in r]
        bad = [r for r in res if "error" in r]
        tot_items = sum(r["n"] for r in good)
        dates = [r["last_date"] for r in good if r.get("last_date")]
        print("P2 list workers=%d pages=%d ok=%d err=%d items=%d "
              "rate=%.2f pages/s (%.1f videos/s) elapsed=%.0fs "
              "date_range=%s..%s errors=%s"
              % (workers, len(pages), len(good), len(bad), tot_items,
                 len(good) / dt, tot_items / dt, dt,
                 min(dates) if dates else "", max(dates) if dates else "",
                 [b["error"][:60] for b in bad[:3]]), flush=True)
    # --- P3: video-page rate at 40 then 60 workers.
    # Collect fresh ids from a few mid-depth list pages first.
    if time.time() - t0 < 420:
        id_pages = list(range(400, 412))
        with ThreadPoolExecutor(max_workers=12) as ex:
            htmls = list(ex.map(
                lambda p: fetch(SITE + "/videos?page=%d&type=new" % p,
                                timeout=60), id_pages))
        ids = []
        for h in htmls:
            if h:
                ids.extend(v["id"] for v in parse_list(h))
        ids = list(dict.fromkeys(ids))
        print("P3 collected %d ids for video-rate test" % len(ids), flush=True)
        for workers, batch in ((40, ids[:100]), (60, ids[100:200])):
            if not batch:
                continue
            t1 = time.time()
            errs = [0]
            oks = [0]

            def _one(vid):
                try:
                    r = fetch_video(vid)
                    if r and r.get("m"):
                        oks[0] += 1
                    else:
                        errs[0] += 1
                except Exception:
                    errs[0] += 1

            with ThreadPoolExecutor(max_workers=workers) as ex:
                list(ex.map(_one, batch))
            dt = time.time() - t1
            print("P3 video workers=%d n=%d ok=%d err=%d rate=%.2f pages/s "
                  "elapsed=%.0fs"
                  % (workers, len(batch), oks[0], errs[0],
                     len(batch) / dt, dt), flush=True)
    else:
        print("P3 skipped: probe elapsed %.0fs already" % (time.time() - t0),
              flush=True)

    print("PROBE done total=%.0fs" % (time.time() - t0), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main({}))
