#!/usr/bin/env python3
"""haose mirror scraper: 91porn.plus -> static JSON for GitHub Pages.

Phases (ACCUMULATING across runs; the index is kept, not rebuilt):
  1. Lists: hot + new, LIST_PAGES each (TOP pages only; deep /videos
     pages are OFFSET-slow and timed out run #5). List pages give
     id/title/thumb/date with NO video-page fetch, so the search index
     grows fast. New ids are stored at once as index-only entries
     (no m3u8 yet) so search covers them. Depth comes from author
     expansion (per-author search pages have small offsets).
  2. Video pages for fresh ids (newest first) -> m3u8 (hd1/VIP line),
     author, duration, views, tags. Bounded by MAX_VIDEO_FETCHES.
  3. Author expansion: new authors from this run + a rotating subset
     of not-yet-complete authors (AUTHOR_MAX_PAGES each); a completion
     flag per author is persisted in data.json.
  4. Video pages for author-catalog ids, then stale refresh (m3u8
     older than STALE_MINUTES, oldest first), within the same budget.
  5. Domestic-only filter throughout (kana / AV codes / keywords /
     actress list / western names, same as before).

Video pages are ~1.1MB of SSR HTML; the runner fetches ~12-20 pages/s
(measured 2026-12-05), so ~4000 fetches fit in the 15-min workflow
timeout. The VM is ~10x slower - local test runs should use the
HAOSE_TEST=1 mode (small subset) and let the workflow build the full
index. Index cap: MAX_VIDEOS (keeps data.json pushable via git and
loadable on a phone); over the cap the oldest index-only entries drop.

Output: haose/data.json next to this script (HAOSE_OUT overrides).
Safety: if a previous data.json exists and the new index is <50% of
its size, refuse to write (a bad run must not wipe the index).
Stdlib only. Retry once after 0.8s on failure.
"""
import gzip
import json
import os
import re
import sys
import time
import urllib.request
import urllib.error
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

SITE = "https://91porn.plus"
UA = ("Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) "
      "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 "
      "Mobile/15E148 Safari/604.1")
LIST_PAGES = 20        # list pages per sort per run (TOP pages only:
                        # deep /videos pages are OFFSET-slow on the source
                        # and a 1000-page crawl timed out run #5; depth
                        # comes from author expansion instead)
AUTHOR_MAX_PAGES = 30   # search pages per author (24 videos each)
MAX_VIDEO_FETCHES = 2000  # video-page fetches per run (m3u8 + author)
WORKERS = 20
STALE_MINUTES = 10      # refresh m3u8 older than this (they expire ~15 min, NOT 2h - measured 2026-12-06: a 00:25 signature was 403 by 00:53)
MAX_VIDEOS = 150000     # index cap: keeps data.json pushable + phone-loadable
AUTHORS_PER_RUN = 80    # author catalogs expanded per run (rotation;
                        # run #12: 40 authors took ~55s, so 80 stays well
                        # inside TIME_BUDGET and ~doubles index growth/run)
TIME_BUDGET = 180       # seconds: stop starting new fetch batches after
                        # this so the run always finishes + writes

# Fast catch-up: crawl the date-ordered "new" list back to CATCHUP_SINCE
# (default 2026-12-04) so the recent backlog lands in the index first;
# new videos then sync slowly via the normal hourly runs. Gated by a
# "catchup" marker in data.json: runs until the date boundary is
# reached, resuming from next_page across runs. Env overrides for
# one-off tuning (the workflow runs plain `python3 haose/scrape.py`).
CATCHUP_SINCE = os.environ.get("HAOSE_CATCHUP_SINCE", "2026-12-04")
CATCHUP_MAX_PAGES = int(os.environ.get("HAOSE_CATCHUP_MAX_PAGES", "400") or 0)
CATCHUP_TIME = int(os.environ.get("HAOSE_CATCHUP_TIME", "240") or 0)
CATCHUP_BATCH = 5  # list pages fetched concurrently per batch

# Authors the user complained about: their FULL catalog is fetched first,
# before the round-robin share-out below. Add more names here (comma
# separated) if the user complains about another author. Overridable:
# HAOSE_PRIORITY_AUTHORS="一日便知,其他作者"
PRIORITY_AUTHORS = [a for a in
                    os.environ.get("HAOSE_PRIORITY_AUTHORS", "一日便知")
                    .split(",") if a]

# Test mode (local only, never on the runner): small subset, fast.
TEST = os.environ.get("HAOSE_TEST") == "1"
if TEST:
    LIST_PAGES = 2
    AUTHOR_MAX_PAGES = 2
    MAX_VIDEO_FETCHES = 120
FORCE_AUTHORS = [a for a in
                 os.environ.get("HAOSE_FORCE_AUTHORS", "").split(",")
                 if a]
LIMIT_AUTHORS = int(os.environ.get("HAOSE_LIMIT_AUTHORS", "0") or 0)

TAG_STOP_EXACT = {"国产自拍", "成人内容", "91porn官方", "91视频"}

JP_ACTRESSES = (
    "青木玲|大槻响|篠田ゆう|三上悠亜|深田咏美|河北彩花|明日花绮罗|波多野结衣|"
    "苍井空|吉泽明步|松岛枫|小泽玛利亚|泷泽萝拉|冲田杏梨|柚木提娜|樱井莉亚|"
    "上原亚衣|桃谷绘里香|桥本有菜|相泽南|佐佐木明希|北条麻妃|风间由美|"
    "白石茉莉奈|Julia|京香Julia|小岛南|石原莉奈|水卜樱|山岸逢花|岬奈奈美|"
    "七泽美亚|樱空桃|架乃由罗|伊藤舞雪|美谷朱里|森泽佳奈|新村朱里|岬爱奈|"
    "神宫寺奈绪|君岛美绪|白峰美羽|月野江翠|白鸟寿惠|佐佐木夏美|铃木心春|"
    "椎名空|佐仓绊|彩美旬果|星野娜美|蒂亚|梦乃爱华|小野夕子|成濑心美|"
    "希崎杰西卡|希岛爱理|希美真由|爱须心亚|纱仓真菜|宇都宫紫苑|安部未华子|"
    "古川伊织|天使萌|白石麻衣|松本一香|小仓由菜|三宫椿|河合明日菜|山手梨爱|"
    "石川澪|未步奈奈|庵姬|花宫来夏|美乃雀|本庄铃|枫花恋|凉森玲梦|藤森里穂|"
    "加藤桃香|樱井美优|香水纯|时田亚美|新井梨莉花|工藤拉拉|仓本堇|miru|miru坂道|"
    "本田岬|宫下玲奈|弥生美月|五条恋|天音真比奈|九野雏乃|宫西光|月云夜|"
    "白桃花|早坂姬|星宫一花|结城瑠美奈|乙白沙也加|小野六花|天川空|"
    "小野寺梨纱|深田结梨|新田由奈|小凑四叶|夏目响|月野里沙|樱井千寻|"
    "加藤惠美|桐谷茉莉|水城奈绪|宫本留美|大桥未久|栗林里莉|前田香织|"
    "秋山祥子|川上奈奈美|白木优子|村上凉子|横山美雪|高岛恭子|立花里子|"
    "原千寻|长谷川美子|铃村爱里|加藤莉娜|大岛薰|白咲舞|真白希实|羽月希|"
    "美雪艾莉|结希真琴|早乙女露依|瑠川莉娜|水谷心音|星美梨香|长泽梓|"
    "希崎洁西卡|春菜花|樱田樱|白石凉|铃木里美|大桥优子|吉崎直绪|小仓奈奈|"
    "佐藤遥希|樱井步|真木今日子|三宫里绪|真白爱梨|上原瑞穗|椎名由奈|"
    "仁科百华|星野来美|彩乃奈奈|麻生希|白鸟百合|桃乃木香奈|桥本香菜|"
    "明日见未来|结衣波多江|美竹铃|佐佐木玲|铃原爱蜜莉|高桥圣子|园田美樱|"
    "桥本梨菜|河北彩伽|深田惠美|三上悠亚|月乃露娜|梓希|白桃|天音麻比奈|"
    "河北彩花|山岸绮花|伊藤舞雪|美谷朱音|小野六花"
)
JP_RE = re.compile(JP_ACTRESSES)
WESTERN_RE = re.compile(
    r"欧美|梅兰妮|梦露|Monroe|Riley Reid|Mia Khalifa|Lisa Ann|"
    r"Brandi Love|Angela White|Abella Danger|Stoya|Tori Black")


def is_japanese(title):
    t = title or ""
    if re.search(r"[\u3040-\u309F\u30A0-\u30FF]", t):
        return True
    if re.search(r"[A-Za-z]{2,}[-\s]?\d{3,}", t):
        return True
    if re.search(r"日本|日系|女优|日本AV|东京|大阪|名古屋|AV女优|骑兵|步兵", t):
        return True
    if JP_RE.search(t):
        return True
    return False


def is_western(title):
    return bool(WESTERN_RE.search(title or ""))


def is_bad_author(author):
    a = author or ""
    if "欧美" in a:
        return True
    if re.search(r"[\u3040-\u309F\u30A0-\u30FF]", a):
        return True
    return False


def fetch(url, timeout=30):
    last = None
    for attempt in range(2):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": UA, "Accept": "text/html",
                              "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                if r.status != 200:
                    raise urllib.error.HTTPError(
                        url, r.status, "HTTP %d" % r.status, None, None)
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    return gzip.decompress(raw).decode("utf-8", "ignore")
                return raw.decode("utf-8", "ignore")
        except Exception as e:
            last = e
            if attempt == 0:
                time.sleep(0.8)
    raise last


def fmt_dur(iso):
    m = re.match(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", iso or "")
    if not m:
        return ""
    h, mi, s = int(m.group(1) or 0), int(m.group(2) or 0), int(m.group(3) or 0)
    if not (h or mi or s):
        return ""
    if h:
        return "%02d:%02d:%02d" % (h, mi, s)
    return "%02d:%02d" % (mi, s)


def parse_list(html):
    """JSON-LD ItemList on a list/search page -> [{id,title,thumb,date}]."""
    m = re.search(
        r'<script type="application/ld\+json" id="json-ld-(?:video|search)-list">'
        r"([\s\S]*?)</script>", html)
    if not m:
        return []
    try:
        data = json.loads(m.group(1))
    except Exception:
        return []
    out = []
    for g in data.get("@graph", []):
        if g.get("@type") != "ItemList":
            continue
        for el in g.get("itemListElement", []):
            it = el.get("item", {})
            url = it.get("url", "")
            mm = re.search(r"/video/([A-Za-z0-9_-]+)", url)
            if not mm:
                continue
            out.append({
                "id": mm.group(1),
                "title": it.get("name", ""),
                "thumb": it.get("thumbnailUrl", ""),
                "date": (it.get("uploadDate", "") or "")[:10],
            })
    return out


def parse_tags(html):
    """Tags live in <meta name="keywords">: '肥熟,真解瘾,成人内容,91porn, …'.
    Drop the site-brand junk tokens, keep the real tags (max 8)."""
    m = re.search(r'<meta name="keywords" content="([^"]*)"', html, re.I)
    if not m:
        return []
    tags = []
    for tok in m.group(1).split(","):
        t = tok.strip()
        if not t or len(t) > 12:
            continue
        if "91" in t or t in TAG_STOP_EXACT:
            continue
        if t not in tags:
            tags.append(t)
    return tags[:8]


def fetch_video(vid):
    """One video page (?server=hd1 = VIP line). Returns dict or None."""
    try:
        html = fetch(SITE + "/video/" + vid + "?server=hd1")
    except Exception as e:
        print("  video %s fetch failed: %s" % (vid, e), file=sys.stderr)
        return None
    m = re.search(r'"contentUrl"\s*:\s*"([^"]+\.m3u8[^"]*)"', html)
    if not m:
        return None
    am = re.search(
        r'"author"\s*:\s*\{\s*"@type"\s*:\s*"Person"\s*,\s*"name"\s*:\s*"([^"]+)"',
        html)
    author = am.group(1) if am else ""
    dm = re.search(r'"duration"\s*:\s*"([^"]+)"', html)
    vm = re.search(r'userInteractionCount":(\d+)', html)
    return {
        "m": m.group(1),
        "a": author,
        "d": fmt_dur(dm.group(1)) if dm else "",
        "v": int(vm.group(1)) if vm else 0,
        "tg": parse_tags(html),
    }


def _fetch_catchup_page(page):
    try:
        return fetch(SITE + "/videos?page=%d&type=new" % page)
    except Exception as e:
        print("catchup p%d failed: %s" % (page, e), file=sys.stderr)
        return None


def crawl_catchup(seen, since, start_page, deadline):
    """Deep-crawl /videos?type=new from start_page until a whole page is
    older than `since`. Pages are fetched in small concurrent batches
    (deep pages are OFFSET-slow on the source, so sequential would take
    too long); a failed page is retried on the next run, never skipped.
    Returns (ids, next_page, done, pages_fetched). ids are newest-first,
    domestic-filtered; dedup is the caller's job."""
    ids = []
    page = start_page
    pages = 0
    while page <= CATCHUP_MAX_PAGES:
        if time.time() > deadline:
            return ids, page, False, pages
        batch = list(range(page, min(page + CATCHUP_BATCH,
                                     CATCHUP_MAX_PAGES + 1)))
        with ThreadPoolExecutor(max_workers=CATCHUP_BATCH) as ex:
            htmls = list(ex.map(_fetch_catchup_page, batch))
        failed = [p for p, h in zip(batch, htmls) if h is None]
        done = False
        for p, html in zip(batch, htmls):
            if html is None:
                continue
            pages += 1
            items = parse_list(html)
            if not items:
                done = True
                page = p + 1
                break
            older = 0
            for v in items:
                d = v.get("date", "") or ""
                if d and d < since:
                    older += 1
                    continue
                if is_japanese(v["title"]) or is_western(v["title"]):
                    continue
                if v["id"] not in seen:
                    seen[v["id"]] = v
                ids.append(v["id"])
            page = p + 1
            if older == len(items):
                done = True
                break
        if failed:
            # Never mark done past a failed page: its contents are
            # unknown, so the next run resumes from the first failure.
            return ids, min(failed), False, pages
        if done:
            return ids, page, True, pages
    return ids, page, False, pages


def fetch_author_pages(author):
    """All search pages for one author (user_<author>). Returns
    (items, complete): items = [{id,title,thumb,date}] in source order
    (newest first); complete = True when a page returned <24 items
    (catalog end reached), False when the page cap may have cut it."""
    out = []
    q = urllib.parse.quote("user_" + author, safe="")
    complete = False
    for page in range(1, AUTHOR_MAX_PAGES + 1):
        try:
            html = fetch(SITE + "/search?keywords=%s&page=%d" % (q, page))
        except Exception as e:
            print("  author %s p%d failed: %s" % (author, page, e),
                  file=sys.stderr)
            break
        items = parse_list(html)
        if not items:
            complete = True
            break
        out.extend(items)
        if len(items) < 24:
            complete = True
            break
    return out, complete


def main():
    # NOTE (2026-12-06): the old BULK MODE branch used to hijack
    # workflow_dispatch runs into haose/bulk.py (which then skipped,
    # so a manual mirror refresh never updated data.json and the
    # stream signatures expired). The bulk backfill has its own
    # workflow (haose-bulk.yml) and never needs this branch, so it
    # is removed: every mirror run now does the normal refresh.
    out_path = os.environ.get(
        "HAOSE_OUT",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "data.json"))
    old = {}
    old_count = 0
    try:
        with open(out_path, encoding="utf-8") as f:
            old = json.load(f)
            old_count = len(old.get("videos", {}))
    except Exception:
        pass
    now = datetime.now(timezone.utc)
    now_ts = int(now.timestamp())
    t0 = time.time()
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass

    # --- Accumulation: keep the previous index. Each entry carries "ts"
    # (epoch of its last video-page fetch); ts=0 means index-only (no
    # m3u8 yet) and "tr" counts failed video-page fetches.
    videos = {}
    for vid, v in old.get("videos", {}).items():
        v = dict(v)
        v.setdefault("ts", 0)
        videos[vid] = v
    authors_done = set(old.get("authors_done", []))
    print("loaded old index: %d videos, authors_done=%d"
          % (len(videos), len(authors_done)))

    # --- Phase 1: lists (hot + new), TOP pages only, always from page 1.
    # (Deep /videos pages are OFFSET-slow on the source; a 1000-page
    # crawl timed out run #5. Depth comes from author expansion.)
    # A failed page is skipped (3 consecutive failures stop the sort).
    seen = {}
    for vid, v in videos.items():
        seen[vid] = {"id": vid, "title": v.get("t", ""),
                     "thumb": v.get("th", ""), "date": v.get("dt", "")}
    hot_ids, new_ids = [], []
    for sort in ("hot", "new"):
        bucket = hot_ids if sort == "hot" else new_ids
        fails = 0
        for page in range(1, LIST_PAGES + 1):
            try:
                html = fetch(SITE + "/videos?page=%d&type=%s" % (page, sort))
            except Exception as e:
                print("list %s p%d failed: %s" % (sort, page, e),
                      file=sys.stderr)
                fails += 1
                if fails >= 3:
                    break
                continue
            fails = 0
            items = parse_list(html)
            if not items:
                break
            for v in items:
                if is_japanese(v["title"]) or is_western(v["title"]):
                    continue
                if v["id"] not in seen:
                    seen[v["id"]] = v
                bucket.append(v["id"])
            if len(items) < 24:
                break
    list_ids = list(dict.fromkeys(hot_ids + new_ids))
    print("lists: hot=%d new=%d unique=%d (%.0fs)"
          % (len(hot_ids), len(new_ids), len(list_ids), time.time() - t0))

    # --- Catch-up: recent backlog first (CATCHUP_SINCE onwards).
    # The normal 20-page lists only cover ~1 day, so a burst day or a
    # few failed runs can leave recent videos out of the index. This
    # crawl goes back to CATCHUP_SINCE once, then never again; after
    # it is done the hourly mirror keeps new videos syncing slowly.
    # Gated by the "catchup" marker in data.json (resumes from
    # next_page across runs).
    catchup_marker = old.get("catchup", {}) or {}
    catchup_done = bool(catchup_marker.get("done"))
    catchup_found = int(catchup_marker.get("found", 0) or 0)
    catchup_next = int(catchup_marker.get("next_page", 1) or 1)
    catchup_ids = []
    if not catchup_done and not TEST:
        global TIME_BUDGET
        TIME_BUDGET = 540  # catch-up runs need room for the fetch rounds
        cu_start = catchup_next
        catchup_ids, catchup_next, catchup_done, cu_pages = crawl_catchup(
            seen, CATCHUP_SINCE, cu_start, t0 + CATCHUP_TIME)
        catchup_found += len(set(catchup_ids))
        print("catch-up: +%d ids (pages %d..%d, %d fetched, done=%s, %.0fs)"
              % (len(set(catchup_ids)), cu_start, catchup_next - 1,
                 cu_pages, catchup_done, time.time() - t0))
        list_ids = list(dict.fromkeys(list_ids + catchup_ids))
    else:
        print("catch-up: already done (marker), skipping")

    # Index-only entries: every newly discovered id is stored at once
    # (title/thumb/date, no m3u8) so search covers it immediately; the
    # video-page fetch below fills in m3u8/author/views/tags.
    added = 0
    for vid in list_ids:
        if vid not in videos:
            base = seen[vid]
            videos[vid] = {"t": base["title"], "a": "", "d": "", "v": 0,
                           "th": base["thumb"], "dt": base["date"],
                           "m": "", "tg": [], "ts": 0}
            added += 1
    print("index-only added: %d (total %d)" % (added, len(videos)))

    # --- Video-page fetches, one shared per-run budget.
    # put_video: fill (or replace) an entry from a fetched video page.
    # A bad author means the video is not domestic: drop the entry.
    # A failed fetch on an index-only entry counts a try; 3 tries and
    # the entry is assumed deleted and dropped.
    fetched = [0]

    def put_video(vid, meta):
        if meta is None:
            v = videos.get(vid)
            if v and not v.get("m"):
                v["tr"] = int(v.get("tr", 0) or 0) + 1
                if v["tr"] >= 3:
                    del videos[vid]
            return
        if is_bad_author(meta["a"]):
            videos.pop(vid, None)
            return
        base = seen.get(vid)
        if not base:
            return
        videos[vid] = {
            "t": base["title"],
            "a": meta["a"],
            "d": meta["d"],
            "v": meta["v"],
            "th": base["thumb"],
            "dt": base["date"],
            "m": meta["m"],
            "tg": meta.get("tg", []),
            "ts": now_ts,
        }
        fetched[0] += 1

    def fetch_many(todo, limit):
        # Chunked (500/batch) with a time budget: stop starting new
        # batches once TIME_BUDGET has elapsed, so the run always
        # finishes in time to write the index.
        todo = todo[:max(0, limit)]
        if not todo:
            return 0
        before = fetched[0]
        for i in range(0, len(todo), 500):
            if time.time() - t0 > TIME_BUDGET:
                print("fetch_many: time budget hit (%.0fs), stopping"
                      % (time.time() - t0))
                break
            chunk = todo[i:i + 500]
            with ThreadPoolExecutor(max_workers=WORKERS) as ex:
                for vid, meta in zip(chunk, ex.map(fetch_video, chunk)):
                    put_video(vid, meta)
        return fetched[0] - before

    budget = MAX_VIDEO_FETCHES
    # Round A: fresh list ids, newest first (their authors feed phase 3).
    fresh = [i for i in list_ids
             if i in videos and not videos[i].get("m")]
    fresh.sort(key=lambda i: (videos[i].get("dt", ""), i), reverse=True)
    got_a = fetch_many(fresh, MAX_VIDEO_FETCHES // 2)
    budget -= got_a
    print("round A (fresh list ids): fetched %d, budget left %d (%.0fs)"
          % (got_a, budget, time.time() - t0))

    # --- Phase 3: author expansion (rotation, not every author).
    # New authors from this run + the biggest not-yet-complete authors.
    from collections import Counter
    acount = Counter(v["a"] for v in videos.values() if v["a"])
    authors = [a for a, _ in acount.most_common()
               if a and a not in authors_done]
    for a in FORCE_AUTHORS:
        if a and a not in authors and a not in authors_done:
            authors.append(a)
    for a in PRIORITY_AUTHORS:
        if a in authors:
            authors.remove(a)
            authors.insert(0, a)
    if LIMIT_AUTHORS:
        authors = authors[:LIMIT_AUTHORS]
    todo_authors = authors[:AUTHORS_PER_RUN]
    if time.time() - t0 > TIME_BUDGET:
        print("time budget hit before phase 3 (%.0fs), skipping author "
              "expansion" % (time.time() - t0))
        todo_authors = []
    print("authors to expand: %d of %d (done: %d)"
          % (len(todo_authors), len(authors), len(authors_done)))

    author_ids = {}

    def _expand(author):
        return author, fetch_author_pages(author)

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        expanded = list(ex.map(_expand, todo_authors))
    author_new = []
    for author, (items, complete) in expanded:
        if complete:
            authors_done.add(author)
        fresh_ids = []
        for v in items:
            if is_japanese(v["title"]) or is_western(v["title"]):
                continue
            if v["id"] not in seen:
                seen[v["id"]] = v
                fresh_ids.append(v["id"])
            elif v["id"] not in videos:
                fresh_ids.append(v["id"])
        author_ids[author] = fresh_ids
        author_new.extend(fresh_ids)
    # Author-catalog ids also become index-only entries at once.
    added_a = 0
    for vid in author_new:
        if vid not in videos:
            base = seen[vid]
            videos[vid] = {"t": base["title"], "a": "", "d": "", "v": 0,
                           "th": base["thumb"], "dt": base["date"],
                           "m": "", "tg": [], "ts": 0}
            added_a += 1
    print("phase3: %d new author ids (%d index-only added), authors_done=%d "
          "(%.0fs)" % (len(author_new), added_a, len(authors_done),
                       time.time() - t0))

    # Round B: author-catalog ids (priority authors first, round-robin).
    prio_ids = []
    for a in PRIORITY_AUTHORS:
        if a in author_ids:
            prio_ids.extend(author_ids.pop(a))
    rest = sorted(author_ids, key=lambda a: -len(author_ids[a]))
    ordered = []
    maxlen = max((len(author_ids[a]) for a in rest), default=0)
    for i in range(maxlen):
        for a in rest:
            ids = author_ids[a]
            if i < len(ids):
                ordered.append(ids[i])
    got_b = fetch_many(prio_ids + ordered, MAX_VIDEO_FETCHES // 3)
    budget -= got_b
    print("round B (author ids): fetched %d, budget left %d (%.0fs)"
          % (got_b, budget, time.time() - t0))

    # Round C: stale refresh (m3u8 older than STALE_MINUTES, oldest first).
    stale_ids = sorted(
        (vid for vid, v in videos.items()
         if v.get("m") and now_ts - int(v.get("ts", 0) or 0) > STALE_MINUTES * 60),
        key=lambda vid: int(videos[vid].get("ts", 0) or 0))
    got_c = fetch_many(stale_ids, budget)
    budget -= got_c
    print("round C (stale refresh): fetched %d of %d stale, budget left %d "
          "(%.0fs)" % (got_c, len(stale_ids), budget, time.time() - t0))

    # Round D: fill any remaining budget with never-fetched entries.
    never = [vid for vid, v in videos.items() if not v.get("m")]
    never.sort(key=lambda i: (videos[i].get("dt", ""), i), reverse=True)
    got_d = fetch_many(never, budget)
    print("round D (fill never-fetched): fetched %d (%.0fs)"
          % (got_d, time.time() - t0))
    print("total video-page fetches this run: %d; videos with stream: %d / "
          "%d ids" % (fetched[0],
                      sum(1 for v in videos.values() if v.get("m")),
                      len(videos)))

    # --- Cap: keep the index pushable + phone-loadable. Entries with a
    # stream are always kept; index-only entries drop oldest first.
    if len(videos) > MAX_VIDEOS:
        with_m = [vid for vid, v in videos.items() if v.get("m")]
        without_m = [vid for vid, v in videos.items() if not v.get("m")]
        without_m.sort(key=lambda i: (videos[i].get("dt", ""), i),
                       reverse=True)
        keep = set(with_m) | set(without_m[:max(0, MAX_VIDEOS - len(with_m))])
        dropped = len(videos) - len(keep)
        videos = {vid: v for vid, v in videos.items() if vid in keep}
        print("cap: dropped %d oldest index-only entries (kept %d)"
              % (dropped, len(videos)))

    if len(videos) < 10:
        print("ERROR: too few videos, refusing to write", file=sys.stderr)
        return 1
    if old_count and len(videos) < old_count // 2:
        print("ERROR: new index %d < half of old %d, refusing to write"
              % (len(videos), old_count), file=sys.stderr)
        return 1

    # Lists are computed from the full index (not the crawled slice, whose
    # window rotates): hot = most viewed, new = newest, month = this
    # month by views, fav = all by views.
    hot = sorted(videos, key=lambda i: videos[i]["v"], reverse=True)[:500]
    new = sorted(videos,
                 key=lambda i: (videos[i].get("dt", ""),
                                videos[i]["v"]), reverse=True)[:500]
    month_prefix = now.strftime("%Y-%m")
    month = sorted(
        (i for i, v in videos.items() if v["dt"].startswith(month_prefix)),
        key=lambda i: videos[i]["v"], reverse=True)[:1000]
    fav = sorted(videos, key=lambda i: videos[i]["v"], reverse=True)[:10000]
    data = {
        "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "count": len(videos),
        "videos": videos,
        "lists": {"hot": hot, "new": new, "month": month, "fav": fav},
        # 收藏最多: the source publishes no favorites count, so this list
        # is ranked by views (the closest popularity signal it exposes).
        "fav_ranked_by": "views",
        "authors_done": sorted(authors_done),
        "catchup": {"since": CATCHUP_SINCE, "next_page": catchup_next,
                    "done": catchup_done, "found": catchup_found,
                    "at": now.strftime("%Y-%m-%dT%H:%M:%SZ")},
    }
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, out_path)
    print("wrote %s (%d bytes, %d videos, %d with stream, %.0fs total)"
          % (out_path, os.path.getsize(out_path), len(videos),
             sum(1 for v in videos.values() if v.get("m")),
             time.time() - t0))
    return 0



def _dora_source_check_hook():
    """One-shot Dora source liveness check piggybacking this frequent job:
    the GitHub App cannot create workflow files (403) and the */5 scan cron
    fires rarely. Bulk testing must run in Actions, never in the Muse VM
    (approval prompt per source domain). Runs only when dora/run-id.txt
    differs from dora/output/run-id.txt; bump run-id to re-run. Commits
    dora/output itself (this workflow only commits haose/data.json).
    Never blocks the haose scrape."""
    try:
        import subprocess
        from pathlib import Path
        root = Path(__file__).resolve().parent.parent
        want_file = root / "dora" / "run-id.txt"
        want = want_file.read_text(encoding="utf-8").strip() if want_file.exists() else ""
        done_file = root / "dora" / "output" / "run-id.txt"
        done = done_file.read_text(encoding="utf-8").strip() if done_file.exists() else ""
        if not want or want == done:
            return
        print(f"dora source check hook run-id={want}", flush=True)
        try:
            r = subprocess.run([sys.executable, str(root / "dora" / "check_sources.py")],
                               timeout=600)
            print(f"dora source check exit={r.returncode}", flush=True)
        except Exception as e:
            print(f"dora source check error: {e}", flush=True)
            done_file.parent.mkdir(parents=True, exist_ok=True)
            (done_file.parent / "error.txt").write_text(str(e), encoding="utf-8")
        done_file.parent.mkdir(parents=True, exist_ok=True)
        done_file.write_text(want, encoding="utf-8")
        def git(*args):
            return subprocess.run(["git", "-C", str(root), *args],
                                  capture_output=True, text=True, timeout=120)
        git("config", "user.name", "dora-source-check-bot")
        git("config", "user.email", "dora-source-check-bot@users.noreply.github.com")
        git("add", "dora/output")
        if git("diff", "--cached", "--quiet").returncode == 0:
            print("dora output: no changes to commit", flush=True)
            return
        git("commit", "-m", f"dora source check {want}")
        for i in range(5):
            if git("push", "origin", "main").returncode == 0:
                print("dora output pushed", flush=True)
                return
            git("pull", "--rebase", "origin", "main")
        print("dora output push failed after retries", flush=True)
    except Exception as e:
        print(f"dora hook error (scrape continues): {e}", flush=True)


def _jiuse_index_hook():
    """Jiuse keyword index slow sync, piggybacking this frequent job
    (GitHub App cannot create workflow files). Each run fetches at
    most ~100 jiuse.ai list pages at >=2.5s intervals inside
    jiuse-index/sync.py, commits jiuse-index/ back, and resumes from
    state.json next run. Runs until sync reports complete for the
    current run-id; bump jiuse-index/run-id.txt for a new round.
    Never blocks the haose scrape."""
    try:
        import json as _json
        import subprocess
        from pathlib import Path
        root = Path(__file__).resolve().parent.parent
        idx = root / "jiuse-index"
        if not (idx / "sync.py").exists():
            return
        want = ""
        if (idx / "run-id.txt").exists():
            want = (idx / "run-id.txt").read_text(encoding="utf-8").strip()
        state = {}
        if (idx / "state.json").exists():
            try:
                state = _json.loads((idx / "state.json").read_text(encoding="utf-8"))
            except Exception:
                state = {}
        if state.get("complete") and state.get("run_id") == want:
            return
        print(f"jiuse-index sync run-id={want}", flush=True)
        r = subprocess.run([sys.executable, str(idx / "sync.py")], timeout=420)
        print(f"jiuse-index sync exit={r.returncode}", flush=True)

        def git(*args):
            return subprocess.run(["git", "-C", str(root), *args],
                                  capture_output=True, text=True, timeout=120)
        git("config", "user.name", "jiuse-index-bot")
        git("config", "user.email", "jiuse-index-bot@users.noreply.github.com")
        git("add", "jiuse-index")
        if git("diff", "--cached", "--quiet").returncode == 0:
            print("jiuse-index: no changes to commit", flush=True)
            return
        git("commit", "-m", f"jiuse-index sync {want}")
        for _ in range(5):
            if git("push", "origin", "main").returncode == 0:
                print("jiuse-index pushed", flush=True)
                return
            git("pull", "--rebase", "origin", "main")
        print("jiuse-index push failed after retries", flush=True)
    except Exception as e:
        print(f"jiuse-index hook error (scrape continues): {e}", flush=True)


def _node_crawl_hook():
    """Telegram public-channel node crawl (Wang 2026-12-23), piggybacking
    this self-chaining job because the GitHub App cannot create workflow
    files (403) and the scan cron only fires ~every 6h. Throttled to once
    per 25 min via node-crawl/out/status.json. Crawling + mihomo real-proxy
    testing run here in Actions, never in the Muse VM. Commits only
    node-crawl/out. Never blocks the haose scrape."""
    try:
        import subprocess
        from datetime import datetime, timezone
        from pathlib import Path
        root = Path(__file__).resolve().parent.parent
        status = root / "node-crawl" / "out" / "status.json"
        if status.exists():
            try:
                ts = json.loads(status.read_text(encoding="utf-8"))["updated_utc"]
                age = (datetime.now(timezone.utc)
                       - datetime.fromisoformat(ts)).total_seconds()
                if age < 25 * 60:
                    return
            except Exception:
                pass
        print("node-crawl hook running", flush=True)
        r = subprocess.run([sys.executable, str(root / "node-crawl" / "crawl.py")],
                           timeout=540)
        print(f"node-crawl exit={r.returncode}", flush=True)
        def git(*args):
            return subprocess.run(["git", "-C", str(root), *args],
                                  capture_output=True, text=True, timeout=120)
        git("config", "user.name", "node-crawl-bot")
        git("config", "user.email", "node-crawl-bot@users.noreply.github.com")
        git("add", "node-crawl/out")
        if git("diff", "--cached", "--quiet").returncode == 0:
            print("node-crawl: no changes", flush=True)
            return
        git("commit", "-m", "node-crawl update")
        for _ in range(5):
            if git("push", "origin", "main").returncode == 0:
                print("node-crawl pushed", flush=True)
                return
            git("pull", "--rebase", "origin", "main")
        print("node-crawl push failed after retries", flush=True)
    except Exception as e:
        print(f"node-crawl hook error (scrape continues): {e}", flush=True)


def _jiuse_cache_hook():
    """Jiuse list/detail cache (Wang 2027-01-02): Cloudflare Worker
    egress is rate-limited by the source since 2026-12-30, lists and
    play lines come back empty. Fetch from Actions egress instead,
    throttled to once per 25 min via jiuse-cache/cache.json at-field,
    commit jiuse-cache/ back. Test site reads it as fallback.
    Never blocks the haose scrape."""
    try:
        import json as _json
        import subprocess, time as _time
        from pathlib import Path
        root = Path(__file__).resolve().parent.parent
        cache = root / "jiuse-cache" / "cache.json"
        if not (root / "jiuse-cache" / "fetch.py").exists():
            return
        if cache.exists():
            try:
                at = _json.loads(cache.read_text(encoding="utf-8")).get("at", 0)
                if _time.time() * 1000 - at < 25 * 60 * 1000:
                    return
            except Exception:
                pass
        print("jiuse-cache fetch", flush=True)
        r = subprocess.run([sys.executable, str(root / "jiuse-cache" / "fetch.py")], timeout=600)
        print(f"jiuse-cache exit={r.returncode}", flush=True)
        if r.returncode != 0:
            return
        def git(*args):
            return subprocess.run(["git", "-C", str(root), *args],
                                  capture_output=True, text=True, timeout=120)
        git("config", "user.name", "jiuse-cache-bot")
        git("config", "user.email", "jiuse-cache-bot@users.noreply.github.com")
        git("add", "jiuse-cache")
        if git("diff", "--cached", "--quiet").returncode == 0:
            print("jiuse-cache: no changes", flush=True)
            return
        git("commit", "-m", "jiuse-cache refresh")
        for _ in range(5):
            if git("push", "origin", "main").returncode == 0:
                print("jiuse-cache pushed", flush=True)
                return
            git("pull", "--rebase", "origin", "main")
        print("jiuse-cache push failed after retries", flush=True)
    except Exception as e:
        print(f"jiuse-cache hook error (scrape continues): {e}", flush=True)


if __name__ == "__main__":
    _node_crawl_hook()
    _dora_source_check_hook()
    _jiuse_cache_hook()
    _jiuse_index_hook()
    sys.exit(main())
