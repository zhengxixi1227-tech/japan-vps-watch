#!/usr/bin/env python3
"""hsex.men / 91lol.im scraper: the ORIGINAL Haose TV ("好色™ Tv").

hsex-ONLY catalog (user decision 2026-12-05 20:45): the 91porn.plus
library is dropped entirely; this scraper builds a FRESH index in
haose-idx-hsex/ and the site is cut over to serve it. No cross-site
dedup, no 91porn.plus re-screen (moot -- single source now).

Site facts (verified from REAL raw HTML fetched 2026-12-05 via a
residential proxy; never guessed from rendered text):
  - List pages: https://hsex.men/list-N.htm (N = 1..1000, 24 videos/page,
    sort tabs ?sort=new / ?sort=hot). No total count. No author on list.
  - Each item: <div class="col-xs-6 col-md-3"><div class="thumbnail">
    <a href="video-{id}.htm">, thumb https://i.hdcdn.store/thumb/{id}.webp
    (background-image + title attr), <var class="duration">MM:SS</var>,
    info "<p>&nbsp;&nbsp;{views}次观看&nbsp;&nbsp;{rel-date}</p>".
  - Video pages: https://hsex.men/video-{id}.htm
    (91lol.im/video-{id}.htm is the same library, same format).
    Fields: 作者：<a href="user.htm?author=...">NAME</a>, 时长：MM:SS,
    观看：N (k suffix), 日期：relative ("1天前") or absolute (2014-11-11).
    Stream: <source id="video-source"
    src="https://cdn.hdcdn.store/<ts>/<token>/hls/<id>/index.m3u8"
    type="application/x-mpegURL" /> -- HLS ONLY, no mp4 anywhere on the
    page (0 mentions), no download button on the source site.
    The m3u8 URL is signed (timestamp + per-fetch token).
  - Dates on list/video pages are RELATIVE ("1天前", "1月前"); convert to
    absolute at fetch time (fetch date is the anchor). Video pages of old
    videos already show an absolute date -- that wins when present.
  - Tags: <meta name="keywords"> holds comma-separated title words.

Output: entries {t,a,d,v,th,dt,m,tg,ts} merged into the fresh sharded
index haose-idx-hsex/ via haose-index/index.py (Index class). No m3u8
is stored in the index -- streams are fetched FRESH on tap via
/api/stream (same design as 91porn.plus; the Worker needs its allowlist
extended to cdn.hdcdn.store before hsex videos can play -- follow-up,
not part of this scraper).
Domestic filter reused from scrape.py as a safety net (viewed range is
all domestic self-shot, not proven for the whole site).

Proxy: hsex blocks datacenter IPs -- the Actions runner's video-page
fetches got HTTP 403 (list pages were fine). ALL fetches go through a
URnetwork residential proxy, via curl subprocess (urllib cannot do
TLS-to-proxy: it sends a plain CONNECT to a TLS port and the proxy
closes the connection). The proxy URL comes from env, never
hardcoded: HSEX_PROXY (single URL) or URN_PROXY_URLS (newline-separated
list) + HSEX_PROXY_INDEX (starting entry; fetch() rotates through the
list on retries, and the 50-road matrix workflow sets the index to the
road number so roads spread across the proxies). The secret is
URN_PROXY_URLS on the repo. No proxy URL is ever printed in logs.

Modes:
  probe [--local-dir D] [--pages N] [--enrich N]
      Fetch (or read local HTML) list pages 1..N, enrich the first M
      videos of page 1, print a per-page report and write probe.json.
      Verifies parsing on the runner before any full run.
  full  Crawl sort=new pages 1..1000 from progress, enrich every video,
      write the fresh index. Resumable via haose/hsex-progress.json;
      commits per chunk; stops at TIME_BUDGET (next dispatch continues).
      Single-task fallback; the 50-road matrix is the fast path.
  sync  New videos only: list pages 1..20 until a page yields zero new
      ids, enrich the new ones. Cheap no-op when nothing is new.
  road --road N
      One of 50 parallel roads: road N lists pages N*20+1..(N+1)*20
      and enriches every video, writing its own staging file
      haose-hsex-staging/road-NN.json (complete entries + listed +
      failed_pages + done flag). Resumable from the staging file; a
      finished road exits immediately. Commits only its own file.
  derive
      Merge all road staging files into the fresh index
      haose-idx-hsex/ (dedup by video id), write meta/idmap/grams/
      order, commit. Idempotent; safe to re-run.
  idscan --chunk N
      One of 200 ID-scan chunks: chunk N scans video IDs
      N*6325+1..(N+1)*6325 (max 1,264,884) with 3 workers, writing
      haose-hsex-idscan/chunk-NN.json (found entries + failed ids +
      done flag). Resumable; a finished chunk exits immediately.
      Skips ids already in haose-idx-hsex/ (no re-fetch).
  derive-idscan
      Merge all idscan chunk files into haose-idx-hsex/ (dedup by
      video id AND by normalized title+author). Idempotent.
Stdlib only. Runs on the Actions runner (the VM cannot reach the site).
"""
import json
import os
import random
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(REPO, "haose-index"))
from scrape import is_japanese, is_western, is_bad_author  # noqa: E402
from index import Index  # noqa: E402

SITE = os.environ.get("HSEX_SITE", "https://hsex.men")
UA = ("Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) "
      "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 "
      "Mobile/15E148 Safari/604.1")
LIST_WORKERS = 20
VIDEO_WORKERS = 40
LIST_BATCH = 25
VIDEO_BATCH = 100
TIME_BUDGET = int(os.environ.get("HSEX_TIME_BUDGET", "1500") or 1500)
MAX_LIST_PAGE = 1000
COMMIT_ENRICH = 2000
IDX_DIR = os.path.join(REPO, "haose-idx-hsex")
PROGRESS_PATH = os.path.join(HERE, "hsex-progress.json")
PROBE_DIR = os.path.join(HERE, "hsex-probe")


def _proxy_urls():
    """Proxy URLs from env (never hardcoded, never logged). HSEX_PROXY
    wins (single URL); else newline-separated URN_PROXY_URLS. The
    secret is URN_PROXY_URLS on the repo. fetch() rotates through the
    list on retries so one dead proxy cannot kill a run."""
    single = os.environ.get("HSEX_PROXY", "").strip()
    if single:
        return [single]
    raw = os.environ.get("URN_PROXY_URLS", "").strip()
    if not raw:
        return []
    return [u.strip() for u in raw.replace(",", "\n").splitlines()
            if u.strip()]


_PROXY_URLS = _proxy_urls()
try:
    _PROXY_START = int(os.environ.get("HSEX_PROXY_INDEX", "0") or 0)
except ValueError:
    _PROXY_START = 0


def _proxy_for(attempt):
    """Proxy URL for this attempt (rotates); empty string = direct."""
    if not _PROXY_URLS:
        return ""
    return _PROXY_URLS[(_PROXY_START + attempt) % len(_PROXY_URLS)]


def fetch(url, timeout=30):
    """Fetch via curl subprocess. urllib cannot do TLS-to-proxy (it
    sends a plain CONNECT to a TLS port and the proxy closes the
    connection); curl handles https:// proxies natively. Retries 3x,
    each attempt on a DIFFERENT proxy (round-robin from
    HSEX_PROXY_INDEX) so one dead proxy cannot kill a run.
    curl's stderr is dropped -- it may name the proxy host -- only the
    exit code, HTTP status and proxy INDEX are ever reported."""
    last = None
    for attempt in range(3):
        proxy = _proxy_for(attempt)
        cmd = ["curl", "-sS", "--compressed",
               "--max-time", str(timeout), "--connect-timeout", "10",
               "-A", UA, "-H", "Accept: text/html",
               "-w", "\n%{http_code}"]
        if proxy:
            cmd += ["-x", proxy]
        cmd.append(url)
        try:
            r = subprocess.run(cmd, capture_output=True,
                               timeout=timeout + 15)
            out = r.stdout.decode("utf-8", "ignore")
            body, _, code = out.rpartition("\n")
            code = code.strip()
            if r.returncode == 0 and code == "200":
                return body
            raise RuntimeError("curl exit %d http %s (proxy idx %d)"
                               % (r.returncode, code or "?",
                                  (_PROXY_START + attempt)
                                  % len(_PROXY_URLS) if _PROXY_URLS
                                  else -1))
        except Exception as e:
            last = e
            if attempt < 2:
                time.sleep(1.0 * (attempt + 1))
    raise last


def parse_views(s):
    s = (s or "").strip().replace(",", "")
    if not s:
        return 0
    m = re.match(r"([\d.]+)\s*k$", s, re.I)
    if m:
        return int(float(m.group(1)) * 1000)
    m = re.match(r"([\d.]+)\s*万$", s)
    if m:
        return int(float(m.group(1)) * 10000)
    m = re.match(r"([\d.]+)", s)
    return int(float(m.group(1))) if m else 0


def rel_to_date(s, anchor):
    """'1天前'/'1月前'/'1小时前'/absolute -> YYYY-MM-DD. anchor = date."""
    s = (s or "").strip()
    if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
        return s
    m = re.match(r"^(\d+)\s*分钟前$", s)
    if m or re.match(r"^(\d+)\s*小时前$", s) or s in ("刚刚", "刚才"):
        return anchor.strftime("%Y-%m-%d")
    m = re.match(r"^(\d+)\s*天前$", s)
    if m:
        return (anchor - timedelta(days=int(m.group(1)))).strftime("%Y-%m-%d")
    m = re.match(r"^(\d+)\s*月前$", s)
    if m:
        return (anchor - timedelta(days=30 * int(m.group(1)))).strftime("%Y-%m-%d")
    m = re.match(r"^(\d+)\s*年前$", s)
    if m:
        return (anchor - timedelta(days=365 * int(m.group(1)))).strftime("%Y-%m-%d")
    return anchor.strftime("%Y-%m-%d")


def parse_list(html, anchor):
    """List page -> [{id,title,thumb,duration,views,rel_date,date}]."""
    out = []
    blocks = re.split(r'<div class="col-xs-6 col-md-3">', html)[1:]
    for b in blocks:
        m = re.search(r'href="video-(\d+)\.htm"', b)
        if not m:
            continue
        vid = m.group(1)
        tm = re.search(r"background-image: url\('([^']+)'\)\" title= \"([^\"]*)\"",
                       b)
        thumb = tm.group(1) if tm else ("https://i.hdcdn.store/thumb/%s.webp"
                                        % vid)
        title = tm.group(2) if tm else ""
        if not title:
            hm = re.search(r"<h5><a[^>]*>([^<]+)</a></h5>", b)
            title = hm.group(1).strip() if hm else ""
        dm = re.search(r'<var class="duration">\s*([0-9:]+)\s*</var>', b)
        dur = dm.group(1).strip() if dm else ""
        im = re.search(r"([\d.,kK万]+)次观看\s*&nbsp;&nbsp;\s*([^<]+)</p>", b)
        views = parse_views(im.group(1)) if im else 0
        rel = im.group(2).strip() if im else ""
        out.append({"id": vid, "title": title, "thumb": thumb,
                    "duration": dur, "views": views, "rel_date": rel,
                    "date": rel_to_date(rel, anchor) if rel else ""})
    return out


def parse_tags(html):
    m = re.search(r'<meta name="keywords" content="([^"]*)"', html, re.I)
    if not m:
        return []
    tags = []
    for tok in m.group(1).split(","):
        t = tok.strip()
        if not t or len(t) > 12:
            continue
        if t not in tags:
            tags.append(t)
    return tags[:8]


def parse_video_title(html):
    """Title from <title>{title} - 好色™ Tv</title>."""
    m = re.search(r"<title>([^<]+?)\s*-\s*好色™ Tv</title>", html)
    return m.group(1).strip() if m else ""


def parse_video(html, anchor):
    """Video page -> {t,a,d,v,dt,tg,m} or None (no stream found)."""
    m = re.search(r'<source id="video-source" src="([^"]+\.m3u8[^"]*)"', html)
    if not m:
        return None
    am = re.search(r"作者：<a href=\"user\.htm\?author=[^\"]*\">([^<]+)</a>", html)
    author = am.group(1).strip() if am else ""
    dm = re.search(r"时长：([0-9:]+)", html)
    vm = re.search(r"观看：([^<]+)", html)
    dtm = re.search(r"日期：([^<]+)", html)
    dt_raw = dtm.group(1).strip() if dtm else ""
    return {
        "t": parse_video_title(html),
        "a": author,
        "d": dm.group(1).strip() if dm else "",
        "v": parse_views(vm.group(1)) if vm else 0,
        "dt": rel_to_date(dt_raw, anchor) if dt_raw else "",
        "tg": parse_tags(html),
        "m": m.group(1),
    }


def fetch_video(vid):
    try:
        html = fetch(SITE + "/video-%s.htm" % vid)
    except Exception as e:
        print("  video %s fetch failed: %s" % (vid, e), file=sys.stderr)
        return None
    anchor = datetime.now(timezone.utc).date()
    return parse_video(html, anchor)


def load_progress():
    try:
        with open(PROGRESS_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"next_page": 1, "done": False, "found": 0}


def save_progress(p):
    p["at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    tmp = PROGRESS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(p, f, ensure_ascii=False)
    os.replace(tmp, PROGRESS_PATH)


def commit(paths, msg):
    import subprocess
    subprocess.run(["git", "config", "user.name", "haose-hsex"],
                   check=False)
    subprocess.run(["git", "config", "user.email",
                    "haose-hsex@users.noreply.github.com"], check=False)
    subprocess.run(["git", "add"] + paths, check=False)
    r = subprocess.run(["git", "diff", "--cached", "--quiet"])
    if r.returncode == 0:
        print("commit: no changes")
        return
    subprocess.run(["git", "commit", "-m", msg, "--quiet"], check=False)
    for i in range(3):
        r = subprocess.run(["git", "push", "origin", "main"])
        if r.returncode == 0:
            print("commit: pushed (%s)" % msg)
            return
        time.sleep(15)
        subprocess.run(["git", "pull", "--rebase", "origin", "main"],
                       check=False)
    print("commit: push FAILED after retries", file=sys.stderr)


def run_probe(args):
    """Small live test: list pages 1..N + enrich first M of page 1."""
    pages = int(args.pages)
    enrich_n = int(args.enrich)
    anchor = datetime.now(timezone.utc).date()
    report = {"site": SITE, "pages": {}, "samples": [], "errors": []}
    local_dir = args.local_dir
    all_items = []
    for page in range(1, pages + 1):
        if local_dir:
            path = os.path.join(local_dir, "hsex-list-%d.html" % page)
            try:
                html = open(path, encoding="utf-8", errors="ignore").read()
            except Exception as e:
                report["errors"].append("list p%d local read: %s" % (page, e))
                continue
        else:
            try:
                html = fetch(SITE + "/list-%d.htm" % page)
            except Exception as e:
                report["errors"].append("list p%d fetch: %s" % (page, e))
                continue
        items = parse_list(html, anchor)
        report["pages"][str(page)] = {
            "count": len(items),
            "first": items[0]["title"] if items else "",
            "last": items[-1]["title"] if items else "",
        }
        print("list p%d: %d videos (first %r, last %r)"
              % (page, len(items),
                 items[0]["title"] if items else "",
                 items[-1]["title"] if items else ""))
        all_items.extend(items)
    todo = all_items[:enrich_n]
    for it in todo:
        if local_dir:
            path = os.path.join(local_dir, "hsex-video-%s.html" % it["id"])
            try:
                html = open(path, encoding="utf-8", errors="ignore").read()
                meta = parse_video(html, anchor)
            except Exception as e:
                meta = None
                report["errors"].append("video %s local: %s" % (it["id"], e))
        else:
            meta = fetch_video(it["id"])
        if meta is None:
            print("video %s: NO STREAM" % it["id"])
            report["errors"].append("video %s: no stream" % it["id"])
            continue
        entry = {"id": it["id"], "t": it["title"], "a": meta["a"],
                 "d": meta["d"] or it["duration"], "v": meta["v"] or it["views"],
                 "th": it["thumb"], "dt": meta["dt"] or it["date"],
                 "m": meta["m"], "tg": meta["tg"], "ts": 0}
        print("video %s: author=%r dur=%s views=%d date=%s stream=%s"
              % (it["id"], meta["a"], entry["d"], entry["v"], entry["dt"],
                 "YES" if meta["m"] else "NO"))
        report["samples"].append(entry)
    os.makedirs(PROBE_DIR, exist_ok=True)
    out = os.path.join(PROBE_DIR, "probe.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=1)
    print("probe wrote %s (%d list videos, %d enriched)"
          % (out, len(all_items), len(report["samples"])))
    bad = [p for p, r in report["pages"].items() if r["count"] != 24]
    if bad:
        print("PROBE WARNING: pages without 24 items: %s" % bad)
    if report["errors"]:
        print("PROBE ERRORS: %s" % report["errors"])
        return 1
    return 0


def enrich_batch(idx, jobs, t_end, t0, now_ts, prog):
    """jobs: [{id,title,thumb,duration,views,date}]; returns (got, removed)."""
    got = 0
    removed = 0
    anchor = datetime.now(timezone.utc).date()
    with ThreadPoolExecutor(max_workers=VIDEO_WORKERS) as ex:
        metas = list(ex.map(fetch_video, [j["id"] for j in jobs]))
    for job, meta in zip(jobs, metas):
        vid = job["id"]
        if meta is None:
            continue
        if is_bad_author(meta["a"]):
            removed += 1
            continue
        if (is_japanese(job["title"]) or is_western(job["title"])):
            removed += 1
            continue
        entry = {"t": job["title"], "a": meta["a"],
                 "d": meta["d"] or job["duration"],
                 "v": meta["v"] or job["views"],
                 "th": job["thumb"], "dt": meta["dt"] or job["date"],
                 "m": meta["m"], "tg": meta["tg"], "ts": now_ts}
        idx.add_or_update(vid, entry)
        got += 1
    return got, removed


def run_full(sync=False):
    """Crawl sort=new list pages, enrich, write fresh index haose-idx-hsex/."""
    t0 = time.time()
    t_end = t0 + TIME_BUDGET
    now = datetime.now(timezone.utc)
    now_ts = int(now.timestamp())
    anchor = now.date()
    prog = load_progress()
    idx = Index(IDX_DIR)
    print("index loaded: %d entries (fresh dir %s)" % (len(idx.meta), IDX_DIR))
    print("progress: next_page=%d done=%s found=%d"
          % (prog.get("next_page", 1), prog.get("done"), prog.get("found", 0)))
    seen_ids = set(idx.id2seq)
    page = 1 if sync else int(prog.get("next_page", 1) or 1)
    max_page = 20 if sync else MAX_LIST_PAGE
    done = bool(prog.get("done"))
    found = int(prog.get("found", 0) or 0)
    enriched_total = 0
    while page <= max_page and time.time() < t_end:
        batch = list(range(page, min(page + LIST_BATCH, max_page + 1)))
        with ThreadPoolExecutor(max_workers=LIST_WORKERS) as ex:
            htmls = list(ex.map(
                lambda p: _fetch_list(p), batch))
        new_jobs = []
        stop = False
        for p, html in zip(batch, htmls):
            if html is None:
                print("list p%d FAILED (retried next run)" % p,
                      file=sys.stderr)
                if sync:
                    continue
                # never mark done past a failed page: resume from it
                prog["next_page"] = p
                save_progress(prog)
                print("stopping at failed page %d" % p)
                idx.write(now.strftime("%Y-%m-%dT%H:%M:%SZ"))
                commit([IDX_DIR, PROGRESS_PATH],
                       "hsex: partial to p%d" % p)
                return 0
            items = parse_list(html, anchor)
            print("list p%d: %d videos" % (p, len(items)))
            if not items:
                done = True
                page = p + 1
                stop = True
                break
            page_new = 0
            for v in items:
                if is_japanese(v["title"]) or is_western(v["title"]):
                    continue
                if v["id"] not in seen_ids:
                    seen_ids.add(v["id"])
                    new_jobs.append(v)
                    page_new += 1
            if sync and page_new == 0:
                print("sync: p%d has no new ids, stopping" % p)
                stop = True
                page = p + 1
                break
            if len(items) < 24:
                done = True
                page = p + 1
                stop = True
            else:
                page = p + 1
        found += len(new_jobs)
        if new_jobs:
            got, removed = enrich_batch(idx, new_jobs, t_end, t0, now_ts,
                                        prog)
            enriched_total += got
            print("enriched %d (removed %d non-domestic), total %d (%.0fs)"
                  % (got, removed, enriched_total, time.time() - t0))
            idx.write(now.strftime("%Y-%m-%dT%H:%M:%SZ"))
            prog["next_page"] = page
            prog["found"] = found
            prog["done"] = done
            save_progress(prog)
            commit([IDX_DIR, PROGRESS_PATH],
                   "hsex: %d videos (to p%d)" % (len(idx.meta), page - 1))
        if stop or done:
            break
        if sync and page > max_page:
            break
    prog["next_page"] = page
    prog["found"] = found
    prog["done"] = done
    save_progress(prog)
    idx.write(now.strftime("%Y-%m-%dT%H:%M:%SZ"))
    commit([IDX_DIR, PROGRESS_PATH],
           "hsex: %d videos done=%s" % (len(idx.meta), done))
    print("FULL DONE: index=%d videos, next_page=%d done=%s (%.0fs)"
          % (len(idx.meta), page, done, time.time() - t0))
    return 0


def _fetch_list(page):
    try:
        return fetch(SITE + "/list-%d.htm" % page)
    except Exception as e:
        print("list p%d failed: %s" % (page, e), file=sys.stderr)
        return None


# ---------------------------------------------------------------- roads
# 50 parallel roads, STATIC partition (no claims needed: one run, one
# road per page range, disjoint staging files, no shared writes).
# Road N owns list pages N*20+1..(N+1)*20 (1000 pages / 50 roads) and
# writes ONLY haose-hsex-staging/road-NN.json. The derive job merges
# all staging files into haose-idx-hsex/ (dedup by video id).
ROADS = 50
PAGES_PER_ROAD = 20
ROAD_VIDEO_WORKERS = 10
ROAD_COMMIT_EVERY = 200  # commit staging after this many enriched
STAGING_DIR = os.path.join(REPO, "haose-hsex-staging")


def road_range(road):
    start = road * PAGES_PER_ROAD + 1
    end = min(start + PAGES_PER_ROAD - 1, MAX_LIST_PAGE)
    return start, end


def road_path(road):
    os.makedirs(STAGING_DIR, exist_ok=True)
    return os.path.join(STAGING_DIR, "road-%02d.json" % road)


def road_commit(paths, msg):
    """Commit + push a road's own files only. Retries the rebase+push
    cycle (50 concurrent roads collide); returns True on pushed/noop."""
    subprocess.run(["git", "config", "user.name", "haose-hsex"],
                   check=False)
    subprocess.run(["git", "config", "user.email",
                    "haose-hsex@users.noreply.github.com"], check=False)
    subprocess.run(["git", "add"] + paths, check=False)
    r = subprocess.run(["git", "diff", "--cached", "--quiet"])
    if r.returncode == 0:
        return True
    subprocess.run(["git", "commit", "-m", msg, "--quiet"], check=False)
    for _ in range(8):
        r = subprocess.run(["git", "pull", "--rebase", "origin", "main"])
        if r.returncode != 0:
            subprocess.run(["git", "rebase", "--abort"], check=False)
            print("road push: rebase conflict", file=sys.stderr)
            return False
        r = subprocess.run(["git", "push", "origin", "main"])
        if r.returncode == 0:
            return True
        time.sleep(5 + random.random() * 10)
    print("road push: FAILED after retries", file=sys.stderr)
    return False


def run_road(road):
    """One static road: list its 20 pages, enrich every video, write
    its staging file. Resumable; a finished road exits immediately."""
    t0 = time.time()
    t_end = t0 + TIME_BUDGET
    start, end = road_range(road)
    ppath = road_path(road)
    now = datetime.now(timezone.utc)
    anchor = now.date()
    now_ts = int(now.timestamp())
    st = {"road": road, "start": start, "end": end, "next_page": start,
          "listed": {}, "videos": [], "failed_pages": [], "done": False}
    if os.path.exists(ppath):
        try:
            st.update(json.load(open(ppath, encoding="utf-8")))
        except Exception:
            pass
    if st.get("done"):
        print("road %d: already done (%d videos)"
              % (road, len(st.get("videos", []))))
        return 0
    listed = st.setdefault("listed", {})
    videos = st.setdefault("videos", [])
    done_ids = {e["id"] for e in videos}

    def save():
        st["updated_at"] = datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ")
        tmp = ppath + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False)
        os.replace(tmp, ppath)

    def commit_now(msg):
        save()
        return road_commit([ppath], "hsex road %02d: %s" % (road, msg))

    # --- list phase: remaining pages (failed pages retried once)
    pages = sorted(set(st.get("failed_pages", [])) |
                   set(range(int(st.get("next_page", start) or start),
                             end + 1)))
    for _rnd in range(2):
        if not pages or time.time() >= t_end:
            break
        todo, pages = pages, []
        for i in range(0, len(todo), LIST_BATCH):
            if time.time() >= t_end:
                pages.extend(todo[i:])
                break
            batch = todo[i:i + LIST_BATCH]
            with ThreadPoolExecutor(max_workers=LIST_WORKERS) as ex:
                htmls = list(ex.map(_fetch_list, batch))
            for p, html in zip(batch, htmls):
                if html is None:
                    pages.append(p)
                    continue
                items = parse_list(html, anchor)
                print("road %d: list p%d: %d videos" % (road, p, len(items)))
                for v in items:
                    if is_japanese(v["title"]) or is_western(v["title"]):
                        continue
                    if v["id"] not in listed and v["id"] not in done_ids:
                        listed[v["id"]] = v
    st["failed_pages"] = sorted(set(pages))
    st["next_page"] = min(pages) if pages else end + 1
    commit_now("listed %d videos (pages %d..%d)"
               % (len(listed), start, end))
    # --- enrich phase: video pages for everything listed (two rounds)
    enriched = 0
    for _rnd in range(2):
        todo = [vid for vid in list(listed) if vid not in done_ids]
        if not todo or time.time() >= t_end:
            break
        for i in range(0, len(todo), VIDEO_BATCH):
            if time.time() >= t_end:
                break
            batch = todo[i:i + VIDEO_BATCH]
            with ThreadPoolExecutor(max_workers=ROAD_VIDEO_WORKERS) as ex:
                metas = list(ex.map(fetch_video, batch))
            for vid, meta in zip(batch, metas):
                item = listed.get(vid)
                if item is None:
                    continue
                if meta is None:
                    continue  # stays listed; retried next round/run
                if is_bad_author(meta["a"]):
                    del listed[vid]
                    continue
                if is_japanese(item["title"]) or is_western(item["title"]):
                    del listed[vid]
                    continue
                videos.append({"id": vid, "t": item["title"],
                               "a": meta["a"],
                               "d": meta["d"] or item["duration"],
                               "v": meta["v"] or item["views"],
                               "th": item["thumb"],
                               "dt": meta["dt"] or item["date"],
                               "m": meta["m"], "tg": meta["tg"],
                               "ts": now_ts})
                done_ids.add(vid)
                del listed[vid]
                enriched += 1
                if enriched % ROAD_COMMIT_EVERY == 0:
                    commit_now("enriched %d" % enriched)
    st["done"] = (not listed) and (not st["failed_pages"])
    save()
    commit_now("%d videos done=%s (%.0fs)"
               % (len(videos), st["done"], time.time() - t0))
    print("ROAD %d DONE: %d videos, %d still listed, failed_pages=%s "
          "done=%s (%.0fs)"
          % (road, len(videos), len(listed), st["failed_pages"],
             st["done"], time.time() - t0))
    return 0


def run_derive():
    """Merge all road staging files into haose-idx-hsex/ (dedup by
    video id). Idempotent; safe to re-run."""
    # The derive job checks out the dispatch-time ref, but fetch jobs push
    # staging AFTER dispatch, so the pinned tree has no road files (run
    # 47528229494 merged 0). Sync to latest main first.
    import subprocess as _sp
    _sp.run(["git", "fetch", "origin", "main"], check=False)
    _sp.run(["git", "checkout", "-B", "main", "origin/main"], check=False)
    idx = Index(IDX_DIR)
    print("derive: index loaded: %d entries" % len(idx.meta))
    counts = {"new": 0, "updated": 0, "skip": 0}
    roads_seen = 0
    staged = 0
    for road in range(ROADS):
        ppath = road_path(road)
        if not os.path.exists(ppath):
            continue
        try:
            st = json.load(open(ppath, encoding="utf-8"))
        except Exception as e:
            print("derive: road %d unreadable: %s" % (road, e),
                  file=sys.stderr)
            continue
        roads_seen += 1
        for e in st.get("videos", []):
            staged += 1
            counts[idx.add_or_update(e["id"], e)] += 1
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    idx.write(now)
    commit([IDX_DIR], "hsex derive: %d videos from %d roads"
           % (len(idx.meta), roads_seen))
    print("DERIVE DONE: %d road files, %d staged videos, merge=%s, "
          "index=%d videos" % (roads_seen, staged, counts, len(idx.meta)))
    return 0


# ---------------------------------------------------------------- idscan
# Full-catalog ID scan: list pages only cover the newest 24k, so the
# rest of the catalog is enumerated by video ID (1..1,264,884).
# 200 chunks x 6,325 IDs; a chunk is scanned by ONE job with 3 workers
# (10 workers x 50 roads got HTTP 429). Chunk state lives in
# haose-hsex-idscan/chunk-NN.json; derive-idscan merges all chunks
# into haose-idx-hsex/ (dedup by video id AND by normalized
# title+author). The idscan workflow self-chains: when a chunk
# finishes the next tops up.
IDSCAN_CHUNKS = 200
IDSCAN_MAX_ID = 1264884
IDSCAN_CHUNK_SIZE = 6325
IDSCAN_WORKERS = 3
IDSCAN_BATCH = 30
IDSCAN_COMMIT_EVERY = 200
IDSCAN_MAX_FAILS = 3
IDSCAN_DIR = os.path.join(REPO, "haose-hsex-idscan")


def fetch_any(url, timeout=30):
    """Like fetch() but returns (http_code, body) and never raises for
    HTTP statuses. 404 is a normal result (no retry -- the id does not
    exist). 429/5xx/connection failures retry up to 3x with exponential
    backoff (2s, 4s), each attempt on a different proxy. Returns
    ("000", "") if curl itself failed after retries. Proxy URLs are
    never logged."""
    last_code, last_body = "000", ""
    for attempt in range(3):
        proxy = _proxy_for(attempt)
        cmd = ["curl", "-sS", "--compressed",
               "--max-time", str(timeout), "--connect-timeout", "10",
               "-A", UA, "-H", "Accept: text/html",
               "-w", "\n%{http_code}"]
        if proxy:
            cmd += ["-x", proxy]
        cmd.append(url)
        try:
            r = subprocess.run(cmd, capture_output=True,
                               timeout=timeout + 15)
            out = r.stdout.decode("utf-8", "ignore")
            body, _, code = out.rpartition("\n")
            code = code.strip()
            if r.returncode == 0 and code:
                if code in ("200", "404"):
                    return code, body
                last_code, last_body = code, body
            else:
                last_code, last_body = code or "000", body
        except Exception:
            last_code, last_body = "000", ""
        if attempt < 2:
            time.sleep(2.0 * (2 ** attempt))
    return last_code, last_body


def fetch_idscan_video(vid):
    """Fetch one video page by id. Returns (status, entry|None).
    status: ok (real video), missing (404, permanent), nostream
    (page exists but no m3u8 -- retryable), failed (fetch error --
    retryable). Entry shape matches road entries."""
    code, html = fetch_any(SITE + "/video-%s.htm" % vid)
    if code == "404":
        return "missing", None
    if code != "200":
        return "failed", None
    anchor = datetime.now(timezone.utc).date()
    meta = parse_video(html, anchor)
    if meta is None:
        return "nostream", None
    now_ts = int(datetime.now(timezone.utc).timestamp())
    return "ok", {"id": str(vid), "t": meta.get("t", ""),
                  "a": meta["a"], "d": meta["d"], "v": meta["v"],
                  "th": "https://i.hdcdn.store/thumb/%s.webp" % vid,
                  "dt": meta["dt"], "m": meta["m"], "tg": meta["tg"],
                  "ts": now_ts}


def idscan_range(chunk):
    start = chunk * IDSCAN_CHUNK_SIZE + 1
    end = min(start + IDSCAN_CHUNK_SIZE - 1, IDSCAN_MAX_ID)
    return start, end


def idscan_path(chunk):
    os.makedirs(IDSCAN_DIR, exist_ok=True)
    return os.path.join(IDSCAN_DIR, "chunk-%02d.json" % chunk)


def _load_indexed_ids():
    """Set of video ids already in haose-idx-hsex/ (str). Fast path:
    idmap/*.json ({id: seq} sharded by first char). Falls back to a
    full Index load if idmap covers <90% of the meta.json count."""
    ids = set()
    total = 0
    try:
        with open(os.path.join(IDX_DIR, "meta.json"),
                  encoding="utf-8") as f:
            total = int(json.load(f).get("count", 0) or 0)
    except Exception:
        total = 0
    idmap_dir = os.path.join(IDX_DIR, "idmap")
    if os.path.isdir(idmap_dir):
        for fn in sorted(os.listdir(idmap_dir)):
            if not fn.endswith(".json"):
                continue
            try:
                with open(os.path.join(idmap_dir, fn),
                          encoding="utf-8") as f:
                    d = json.load(f)
                if isinstance(d, dict):
                    ids.update(str(k) for k in d.keys())
                elif isinstance(d, list):
                    ids.update(str(x) for x in d)
            except Exception:
                continue
    if total and len(ids) < 0.9 * total:
        try:
            idx = Index(IDX_DIR)
            ids = set(str(k) for k in idx.id2seq.keys())
        except Exception:
            pass
    return ids


def _norm_ta(s):
    """Normalize title/author for dedup: whitespace removed, ASCII
    lowercased."""
    return re.sub(r"\s+", "", s or "").lower()


def run_idscan(chunk):
    """Scan one chunk of video IDs. Phase 1 retries failed IDs from
    previous runs; phase 2 forward-scans from next_id. Resumable from
    the chunk state file; a finished chunk exits immediately."""
    t0 = time.time()
    t_end = t0 + TIME_BUDGET
    start, end = idscan_range(chunk)
    ppath = idscan_path(chunk)
    now = datetime.now(timezone.utc)
    now_ts = int(now.timestamp())
    st = {"chunk": chunk, "start": start, "end": end,
          "next_id": start, "found": [], "failed": {}, "done": False}
    if os.path.exists(ppath):
        try:
            st.update(json.load(open(ppath, encoding="utf-8")))
        except Exception:
            pass
    if st.get("done"):
        print("idscan chunk %d: already done (%d videos)"
              % (chunk, len(st.get("found", []))))
        return 0
    found = st.setdefault("found", [])
    failed = st.setdefault("failed", {})
    found_ids = {e["id"] for e in found}
    indexed = _load_indexed_ids()
    print("idscan chunk %d: ids %d..%d, %d already indexed"
          % (chunk, start, end, len(indexed)))

    def save():
        st["updated_at"] = datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ")
        tmp = ppath + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False)
        os.replace(tmp, ppath)

    def commit_now(msg):
        save()
        return road_commit([ppath], "hsex idscan chunk %02d: %s"
                           % (chunk, msg))

    def handle(vid, status, entry):
        """Apply one fetch result. Returns True if a video was kept."""
        vid = str(vid)
        if status == "ok" and entry is not None:
            if is_bad_author(entry["a"]):
                failed.pop(vid, None)
                return False
            if is_japanese(entry["t"]) or is_western(entry["t"]):
                failed.pop(vid, None)
                return False
            if vid not in found_ids:
                found.append(entry)
                found_ids.add(vid)
            failed.pop(vid, None)
            return True
        if status == "missing":
            failed.pop(vid, None)
            return False
        # nostream / failed: retryable; count failures, drop at MAX_FAILS
        n = int(failed.get(vid, 0) or 0) + 1
        if n >= IDSCAN_MAX_FAILS:
            failed.pop(vid, None)
        else:
            failed[vid] = n
        return False

    # --- phase 1: retry failed IDs
    if failed and time.time() < t_end:
        todo = sorted(int(v) for v in list(failed.keys()))
        print("idscan chunk %d: retrying %d failed ids"
              % (chunk, len(todo)))
        for i in range(0, len(todo), IDSCAN_BATCH):
            if time.time() >= t_end:
                break
            batch = todo[i:i + IDSCAN_BATCH]
            with ThreadPoolExecutor(max_workers=IDSCAN_WORKERS) as ex:
                results = list(ex.map(fetch_idscan_video, batch))
            for vid, (status, entry) in zip(batch, results):
                handle(vid, status, entry)
            save()
    # --- phase 2: forward scan from next_id
    next_id = int(st.get("next_id", start) or start)
    committed_at = 0
    while next_id <= end and time.time() < t_end:
        batch = list(range(next_id, min(next_id + IDSCAN_BATCH, end + 1)))
        todo = [v for v in batch if str(v) not in indexed
                and str(v) not in found_ids]
        if todo:
            with ThreadPoolExecutor(max_workers=IDSCAN_WORKERS) as ex:
                results = list(ex.map(fetch_idscan_video, todo))
            for vid, (status, entry) in zip(todo, results):
                handle(vid, status, entry)
        next_id = batch[-1] + 1
        st["next_id"] = next_id
        if len(found) - committed_at >= IDSCAN_COMMIT_EVERY:
            commit_now("found %d" % len(found))
            committed_at = len(found)
        else:
            save()
    # tail jump: if everything left is already indexed, skip to the end
    if next_id <= end:
        rest = [v for v in range(next_id, end + 1)
                if str(v) not in indexed and str(v) not in found_ids]
        if not rest:
            next_id = end + 1
            st["next_id"] = next_id
    st["done"] = (next_id > end) and (not failed)
    save()
    commit_now("%d videos done=%s (%.0fs)"
               % (len(found), st["done"], time.time() - t0))
    print("IDSCAN %d DONE: %d videos, %d failed ids, done=%s (%.0fs)"
          % (chunk, len(found), len(failed), st["done"],
             time.time() - t0))
    return 0


def _derive_push_idscan(msg):
    """Commit + push the index dir. Returns True if pushed (or there
    was nothing to push). Retries pull --rebase + push up to 3x."""
    subprocess.run(["git", "config", "user.name", "haose-hsex"],
                   check=False)
    subprocess.run(["git", "config", "user.email",
                    "haose-hsex@users.noreply.github.com"], check=False)
    subprocess.run(["git", "add", IDX_DIR], check=False)
    r = subprocess.run(["git", "diff", "--cached", "--quiet"])
    if r.returncode == 0:
        return True
    subprocess.run(["git", "commit", "-m", msg, "--quiet"], check=False)
    for _ in range(3):
        r = subprocess.run(["git", "push", "origin", "main"])
        if r.returncode == 0:
            return True
        time.sleep(10)
        subprocess.run(["git", "pull", "--rebase", "origin", "main"],
                       check=False)
    return False


def run_derive_idscan():
    """Merge all idscan chunk files into haose-idx-hsex/ (dedup by
    video id AND by normalized title+author). Idempotent; safe to
    re-run. Retries the whole merge up to 3x on push failure,
    resetting to origin/main and re-merging. Returns 1 if it cannot
    push."""
    import subprocess as _sp
    for attempt in range(3):
        _sp.run(["git", "fetch", "origin", "main"], check=False)
        _sp.run(["git", "checkout", "-B", "main", "origin/main"],
                check=False)
        idx = Index(IDX_DIR)
        print("derive-idscan: index loaded: %d entries (attempt %d)"
              % (len(idx.meta), attempt + 1))
        # TA set from entries already in the index.
        # meta entry: [id, t, a, d, v, dt, tg, ts]
        ta_seen = set()
        for e in idx.meta.values():
            ta_seen.add(_norm_ta(e[1]) + "\x00" + _norm_ta(e[2]))
        counts = {"new": 0, "updated": 0, "skip": 0, "dup_ta": 0}
        chunks_seen = 0
        staged = 0
        for chunk in range(IDSCAN_CHUNKS):
            ppath = idscan_path(chunk)
            if not os.path.exists(ppath):
                continue
            try:
                st = json.load(open(ppath, encoding="utf-8"))
            except Exception as e:
                print("derive-idscan: chunk %d unreadable: %s"
                      % (chunk, e), file=sys.stderr)
                continue
            chunks_seen += 1
            for e in st.get("found", []):
                staged += 1
                ta = (_norm_ta(e.get("t", "")) + "\x00"
                      + _norm_ta(e.get("a", "")))
                if ta in ta_seen:
                    counts["dup_ta"] += 1
                    continue
                r = idx.add_or_update(e["id"], e)
                counts[r] = counts.get(r, 0) + 1
                if r in ("new", "updated"):
                    ta_seen.add(ta)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        idx.write(now)
        ok = _derive_push_idscan(
            "hsex idscan derive: %d videos from %d chunks"
            % (len(idx.meta), chunks_seen))
        print("DERIVE-IDSCAN attempt %d: %d chunk files, %d staged, "
              "merge=%s, index=%d videos, pushed=%s"
              % (attempt + 1, chunks_seen, staged, counts,
                 len(idx.meta), ok))
        if ok:
            return 0
        print("derive-idscan: push failed, retrying whole merge",
              file=sys.stderr)
    print("derive-idscan: push FAILED after 3 attempts", file=sys.stderr)
    return 1



def main():
    import argparse
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    pp = sub.add_parser("probe")
    pp.add_argument("--local-dir", default="")
    pp.add_argument("--pages", default="2")
    pp.add_argument("--enrich", default="3")
    sub.add_parser("full")
    sub.add_parser("sync")
    pr = sub.add_parser("road")
    pr.add_argument("--road", type=int, required=True)
    sub.add_parser("derive")
    pi = sub.add_parser("idscan")
    pi.add_argument("--chunk", type=int, required=True)
    sub.add_parser("derive-idscan")
    args = ap.parse_args()
    if args.cmd == "probe":
        return run_probe(args)
    if args.cmd == "full":
        return run_full(sync=False)
    if args.cmd == "road":
        return run_road(args.road)
    if args.cmd == "derive":
        return run_derive()
    if args.cmd == "idscan":
        return run_idscan(args.chunk)
    if args.cmd == "derive-idscan":
        return run_derive_idscan()
    return run_full(sync=True)


if __name__ == "__main__":
    sys.exit(main())
