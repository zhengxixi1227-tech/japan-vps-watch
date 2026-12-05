#!/usr/bin/env python3
"""BULK-BACKFILL PROBE 3 (temporary, 2026-12-05). Page-stability check:
is /videos?type=new pagination stable over minutes? Probe 1 (08:33) saw
page 24000 = 2021-12-02; probe 2 (08:46) saw page 24000 = 2021-12-04.
If the same page number shows different videos minutes apart, page-range
checkpointing needs overlap/re-verification. Also confirms the tail.
Writes NOTHING to the repo; results to stdout (Actions log). Stdlib only.
"""
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from scrape import SITE, fetch, parse_list  # noqa: E402


def snap(page):
    """(page, n, first_date, last_date, first3 ids, last id, secs)."""
    t0 = time.time()
    try:
        html = fetch(SITE + "/videos?page=%d&type=new" % page, timeout=60)
    except Exception as e:
        return {"page": page, "error": str(e)[:100]}
    items = parse_list(html)
    ids = [v["id"] for v in items]
    return {"page": page, "n": len(items),
            "first_date": items[0]["date"] if items else "",
            "last_date": items[-1]["date"] if items else "",
            "first3": ids[:3], "last": ids[-1] if ids else "",
            "secs": round(time.time() - t0, 1)}


def main(cfg):
    t0 = time.time()
    print("PROBE3 start", flush=True)

    # S1: same page 24000 three times, ~90s apart
    for i in range(3):
        r = snap(24000)
        print("S1 t+%ds page 24000: %s" % (int(time.time() - t0),
              json.dumps(r, ensure_ascii=False)), flush=True)
        if i < 2:
            time.sleep(90)

    # S2: two SIMULTANEOUS fetches of page 24000 (same run, same second)
    with ThreadPoolExecutor(max_workers=2) as ex:
        a, b = list(ex.map(lambda _: snap(24000), [0, 1]))
    print("S2 simultaneous page 24000 A: %s"
          % json.dumps(a, ensure_ascii=False), flush=True)
    print("S2 simultaneous page 24000 B: %s"
          % json.dumps(b, ensure_ascii=False), flush=True)
    print("S2 identical ids: %s"
          % (a.get("first3") == b.get("first3")
             and a.get("last") == b.get("last")), flush=True)

    # S3: pages 23990-24010 snapshot (monotonicity + boundary location)
    with ThreadPoolExecutor(max_workers=10) as ex:
        res = list(ex.map(snap, list(range(23990, 24011))))
    for r in res:
        print("S3 %s" % json.dumps(r, ensure_ascii=False), flush=True)

    # S4: tail pages (last full + partial + beyond end)
    with ThreadPoolExecutor(max_workers=3) as ex:
        tail = list(ex.map(snap, [28348, 28349, 28350]))
    for r in tail:
        print("S4 %s" % json.dumps(r, ensure_ascii=False), flush=True)

    print("PROBE3 done total=%.0fs" % (time.time() - t0), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main({}))
