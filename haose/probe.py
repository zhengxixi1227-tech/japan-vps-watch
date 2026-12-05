#!/usr/bin/env python3
"""BULK-BACKFILL PROBE 2 (temporary, 2026-12-05). Runs on the Actions runner
only, via the haose-mirror workflow, when haose/probe.json exists.
Mode "endfind" (cfg):
  - find the true last page of /videos?type=new (adaptive bisection)
  - duplicate ids / date monotonicity across pages 24000-24009
  - /embed/<id> size + fields (smaller enrichment source?)
  - video-page wire size (compressed vs decompressed)
  - sustained video-page rate: 120s at 40 workers, error rate over time
Writes NOTHING to the repo; all results go to stdout (Actions log).
Stdlib only. Safe to delete after the probe.
"""
import gzip
import json
import re
import sys
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from scrape import SITE, UA, fetch, parse_list, fetch_video  # noqa: E402


def timed_fetch_list(page, timeout=90):
    t0 = time.time()
    try:
        html = fetch(SITE + "/videos?page=%d&type=new" % page, timeout=timeout)
    except Exception as e:
        return {"page": page, "error": str(e)[:120],
                "secs": round(time.time() - t0, 1)}
    items = parse_list(html)
    return {"page": page, "n": len(items),
            "first_date": items[0]["date"] if items else "",
            "last_date": items[-1]["date"] if items else "",
            "secs": round(time.time() - t0, 1)}


def page_count(page, timeout=90):
    """Just the item count of one list page (-1 on error)."""
    r = timed_fetch_list(page, timeout=timeout)
    return r.get("n", -1), r


def main(cfg):
    t0 = time.time()
    print("PROBE2 start cfg=%s" % json.dumps(cfg), flush=True)

    # --- E1: adaptive bisection for the last full page.
    # Invariant: lo is full (24), hi is not-full (<24 or error/empty).
    lo, hi = 24000, None
    probes = [26000, 32000, 40000, 50000, 80000]
    with ThreadPoolExecutor(max_workers=5) as ex:
        res = list(ex.map(page_count, probes))
    for p, (n, r) in zip(probes, res):
        print("E1 probe page %d -> n=%s %s" % (p, n, r), flush=True)
        if n == 24:
            lo = max(lo, p)
        elif n >= 0:
            hi = p if hi is None else min(hi, p)
    if hi is None:
        hi = 160000
        n, r = page_count(hi)
        print("E1 probe page %d -> n=%s %s" % (hi, n, r), flush=True)
        if n == 24:
            lo = hi
            hi = 320000
            n, r = page_count(hi)
            print("E1 probe page %d -> n=%s %s" % (hi, n, r), flush=True)
    while hi - lo > 1 and time.time() - t0 < 240:
        mid = (lo + hi) // 2
        n, r = page_count(mid)
        print("E1 bisect page %d -> n=%s secs=%s" % (mid, n, r.get("secs")),
              flush=True)
        if n == 24:
            lo = mid
        elif n >= 0:
            hi = mid
        else:
            print("E1 bisect page %d error, treating as hi" % mid, flush=True)
            hi = mid
    print("E1 RESULT: last full page=%d, first non-full page=%d "
          "(~%d videos)" % (lo, hi, lo * 24), flush=True)

    # --- E2: duplicates + date monotonicity, pages 24000-24009
    with ThreadPoolExecutor(max_workers=10) as ex:
        res = list(ex.map(lambda p: timed_fetch_list(p, timeout=60),
                          list(range(24000, 24010))))
    print("E2 pages 24000-24009: %s"
          % json.dumps([(r.get("page"), r.get("n"), r.get("first_date"),
                         r.get("last_date")) for r in res],
                        ensure_ascii=False), flush=True)
    # duplicate check needs ids: refetch is cheap, but parse again from
    # the same fetch is not stored; do a light id pass instead.
    with ThreadPoolExecutor(max_workers=10) as ex:
        htmls = list(ex.map(
            lambda p: fetch(SITE + "/videos?page=%d&type=new" % p,
                            timeout=60), list(range(24000, 24010))))
    ids = []
    for h in htmls:
        if h:
            ids.extend(v["id"] for v in parse_list(h))
    print("E2 ids: total=%d unique=%d dup=%d"
          % (len(ids), len(set(ids)), len(ids) - len(set(ids))), flush=True)

    # --- E3: /embed/<id> as a smaller enrichment source?
    if ids:
        vid = ids[0]
        try:
            req = urllib.request.Request(
                SITE + "/embed/" + vid,
                headers={"User-Agent": UA, "Accept": "text/html",
                         "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=30) as r:
                raw = r.read()
                enc = r.headers.get("Content-Encoding")
            dec = gzip.decompress(raw) if enc == "gzip" else raw
            html = dec.decode("utf-8", "ignore")
            print("E3 embed %s: wire=%dB raw=%dB author=%s duration=%s "
                  "views=%s contentUrl=%s"
                  % (vid, len(raw), len(dec),
                     bool(re.search(r'"author"', html)),
                     bool(re.search(r'"duration"', html)),
                     bool(re.search(r'userInteractionCount', html)),
                     bool(re.search(r'\.m3u8', html))), flush=True)
        except Exception as e:
            print("E3 embed FAILED: %s" % e, flush=True)
        # video page wire size for comparison
        try:
            req = urllib.request.Request(
                SITE + "/video/" + vid + "?server=hd1",
                headers={"User-Agent": UA, "Accept": "text/html",
                         "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=30) as r:
                raw = r.read()
                enc = r.headers.get("Content-Encoding")
            dec = gzip.decompress(raw) if enc == "gzip" else raw
            print("E3 video page %s: wire=%dB raw=%dB"
                  % (vid, len(raw), len(dec)), flush=True)
        except Exception as e:
            print("E3 video page size FAILED: %s" % e, flush=True)

    # --- E4: sustained video-page rate, 120s at 40 workers.
    # Fresh ids from mid-depth pages.
    id_pages = list(range(600, 640))
    with ThreadPoolExecutor(max_workers=20) as ex:
        htmls = list(ex.map(
            lambda p: fetch(SITE + "/videos?page=%d&type=new" % p,
                            timeout=60), id_pages))
    vids = []
    for h in htmls:
        if h:
            vids.extend(v["id"] for v in parse_list(h))
    vids = list(dict.fromkeys(vids))
    print("E4 collected %d ids" % len(vids), flush=True)
    stats = {"ok": 0, "err": 0, "t": []}

    def _one(vid):
        t1 = time.time()
        try:
            r = fetch_video(vid)
            if r and r.get("m"):
                stats["ok"] += 1
            else:
                stats["err"] += 1
        except Exception:
            stats["err"] += 1
        stats["t"].append(time.time() - t1)

    deadline = time.time() + 120
    e4_start = time.time()
    batch_no = 0
    with ThreadPoolExecutor(max_workers=40) as ex:
        while time.time() < deadline and batch_no * 100 < len(vids):
            batch = vids[batch_no * 100:(batch_no + 1) * 100]
            if not batch:
                break
            bt = time.time()
            list(ex.map(_one, batch))
            print("E4 batch %d: 100 videos in %.1fs (ok=%d err=%d so far)"
                  % (batch_no, time.time() - bt, stats["ok"], stats["err"]),
                  flush=True)
            batch_no += 1
    n = len(stats["t"])
    lat = sorted(stats["t"]) if n else [0]
    print("E4 RESULT: %d video fetches in %.0fs -> %.2f/s ok=%d err=%d "
          "latency median=%.2fs p95=%.2fs max=%.2fs"
          % (n, time.time() - e4_start, n / max(1, time.time() - e4_start),
             stats["ok"], stats["err"],
             lat[len(lat) // 2], lat[int(len(lat) * 0.95)], lat[-1]),
          flush=True)

    print("PROBE2 done total=%.0fs" % (time.time() - t0), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main({}))
