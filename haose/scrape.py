#!/usr/bin/env python3
"""haose mirror scraper: 91porn.plus -> sharded static JSON for GitHub Pages.

Phases (ACCUMULATING across runs; the index is kept, not rebuilt):
  1. Lists: hot + new, LIST_PAGES each (TOP pages only). List pages give
     id/title/thumb/date with NO video-page fetch, so the search index
     grows fast. New ids are stored at once as index-only entries
     (no m3u8 yet) so search covers them.
  1b. Deep lists: systematic full-catalog coverage. Works through
      /videos pages in order (hot, then new) from a persisted cursor
      (progress.json deep[sort]), bounded per run (DEEP_LIST_PAGES /
      DEEP_LIST_SECONDS) so the m3u8 fills still get time. A page
      returning <24 items ends that sort. Depth ALSO comes from author
      expansion (per-author search pages have small offsets).
  2. Video pages for fresh ids (newest first) -> m3u8 (hd1/VIP line),
     author, duration, views, tags. Bounded by MAX_VIDEO_FETCHES.
  3. Author expansion: new authors from this run + a rotating subset
     of not-yet-complete authors (AUTHOR_MAX_PAGES each); a completion
     flag per author is persisted in progress.json.
  4. Video pages for author-catalog ids, then stale refresh (m3u8
     older than STALE_MINUTES, oldest first), within the same budget.
  5. Domestic-only filter throughout (kana / AV codes / keywords /
     actress list / western names, same as before), PLUS a Chinese-
     title filter: only videos whose title contains at least one
     Chinese character (CJK) are kept; pure English / numbers-only
     titles are dropped (not stored, not shown).

SHARDING: the full source is ~560k videos, too big for one file
(GitHub per-file limit ~100MB; a 150k-video file is ~45MB). Videos are
split across NUM_SHARDS files (haose/data-0.json ... data-3.json) by
crc32(id) % NUM_SHARDS, each holding at most ~SHARD_CAP videos.
Global lists (hot/new/month/fav) go in haose/lists.json (small).
Progress (authors_done, deep-list cursors) goes in haose/progress.json.
The site loads lists.json + all shard files and merges them.
Only shards whose content changed are rewritten each run.

The workflow's commit step only runs `git add haose/data.json`, so this
script stages its own outputs (git add data-*.json lists.json
progress.json) at the end; the workflow then commits whatever is
staged. The legacy single haose/data.json is migrated into shards on
the first sharded run but deliberately LEFT in place (not deleted):
deleting it makes the workflow's `git add haose/data.json` fail
("pathspec did not match any files") because the path no longer
matches anything, and the workflow file cannot be changed via the
API. The stale data.json is harmless (the site no longer reads it)
and serves as a fallback if the shards are ever lost.

Video pages are ~1.1MB of SSR HTML; the runner fetches ~12-20 pages/s
(measured 2026-12-05), so ~4000 fetches fit in the 15-min workflow
timeout. The VM is ~10x slower - local test runs should use the
HAOSE_TEST=1 mode (small subset) and let the workflow build the full
index. NO index cap: nothing is dropped for size (sharding holds it all);
if a shard ever exceeds SHARD_CAP a warning is printed.
Safety: if the new index is <50% of the loaded one, refuse to write
(a bad run must not wipe the index).
Stdlib only. Retry once after 0.8s on failure.
"""
import gzip
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
import urllib.error
import urllib.parse
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

SITE = "https://91porn.plus"
UA = ("Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) "
      "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 "
      "Mobile/15E148 Safari/604.1")
LIST_PAGES = 20        # list pages per sort per run (TOP pages only)
AUTHOR_MAX_PAGES = 30   # search pages per author (24 videos each)
MAX_VIDEO_FETCHES = 2000  # video-page fetches per run (m3u8 + author)
WORKERS = 20
STALE_MINUTES = 90      # refresh m3u8 older than this (they expire ~2h)
AUTHORS_PER_RUN = 80    # author catalogs expanded per run (rotation;
                        # run #12: 40 authors took ~55s, so 80 stays well
                        # inside TIME_BUDGET and ~doubles index growth/run)
TIME_BUDGET = 180       # seconds: stop starting new fetch batches after
                        # this so the run always finishes + writes
NUM_SHARDS = 4          # data-0.json .. data-3.json; 560k / 4 = 140k each
SHARD_CAP = 140000      # soft per-shard target (warning only, never drops)
DEEP_LIST_PAGES = 100   # deep /videos pages per sort per run (hot + new
                        # each get up to this many; DEEP_LIST_SECONDS is
                        # the shared time cap for the whole deep phase)
DEEP_LIST_SECONDS = 45  # max seconds spent on the deep-list phase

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
    DEEP_LIST_PAGES = 4
    DEEP_LIST_SECONDS = 10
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
    "加藤桃香|樱井美优|香水纯|时田亚美|新井梨莉花|工藤拉拉|仓本堇|miru|"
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
CJK_RE = re.compile(r"[\u4e00-\u9fff]")


def has_chinese(title):
    """Keep only videos whose title contains at least one Chinese
    character (CJK). Pure English / numbers / symbols titles are
    dropped (display-and-storage filter, on top of the domestic-only
    filter)."""
    return bool(CJK_RE.search(title or ""))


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


def shard_of(vid):
    """Deterministic shard for a video id (stable across runs)."""
    return zlib.crc32(vid.encode("utf-8")) % NUM_SHARDS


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
    out_path = os.environ.get(
        "HAOSE_OUT",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "data.json"))
    base_dir = os.path.dirname(os.path.abspath(out_path))
    if TEST and "HAOSE_OUT" not in os.environ:
        import tempfile
        base_dir = tempfile.mkdtemp(prefix="haose_test_")
        print("TEST mode: writing shards to %s" % base_dir)
    shard_paths = [os.path.join(base_dir, "data-%d.json" % i)
                   for i in range(NUM_SHARDS)]
    lists_path = os.path.join(base_dir, "lists.json")
    progress_path = os.path.join(base_dir, "progress.json")
    legacy_path = os.path.join(base_dir, "data.json")
    now = datetime.now(timezone.utc)
    now_ts = int(now.timestamp())
    t0 = time.time()
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass

    # --- Load: all shards + progress, else migrate the legacy data.json.
    # Each entry carries "ts" (epoch of its last video-page fetch);
    # ts=0 means index-only (no m3u8 yet) and "tr" counts failed fetches.
    videos = {}
    loaded_shards = {}
    for i, sp in enumerate(shard_paths):
        try:
            with open(sp, encoding="utf-8") as f:
                d = json.load(f)
                loaded_shards[i] = d.get("videos", {})
        except Exception:
            loaded_shards[i] = {}
        for vid, v in loaded_shards[i].items():
            v = dict(v)
            v.setdefault("ts", 0)
            videos[vid] = v
    authors_done = set()
    deep = {"hot": 21, "new": 21}
    try:
        with open(progress_path, encoding="utf-8") as f:
            prog = json.load(f)
            authors_done = set(prog.get("authors_done", []))
            deep = prog.get("deep", {"hot": 21, "new": 21})
            deep.setdefault("hot", 21)
            deep.setdefault("new", 21)
    except Exception:
        pass
    migrated = False
    if not videos:
        # No shards yet: migrate the legacy single data.json (first
        # sharded run). Its authors_done carries over too.
        try:
            with open(legacy_path, encoding="utf-8") as f:
                old = json.load(f)
                for vid, v in old.get("videos", {}).items():
                    v = dict(v)
                    v.setdefault("ts", 0)
                    videos[vid] = v
                authors_done |= set(old.get("authors_done", []))
                migrated = True
                print("migrated legacy data.json: %d videos, "
                      "authors_done=%d" % (len(videos), len(authors_done)))
        except Exception:
            pass
    # Purge: keep only videos whose title contains Chinese characters.
    # (Drops English-titled / numbers-only videos already stored.)
    purged = 0
    for vid in list(videos):
        if not has_chinese(videos[vid].get("t", "")):
            del videos[vid]
            purged += 1
    if purged:
        print("purged %d videos with no Chinese characters in title"
              % purged)
    old_count = len(videos)
    print("loaded index: %d videos, authors_done=%d, deep=%s"
          % (len(videos), len(authors_done), deep))

    # --- Phase 1: lists (hot + new), TOP pages only, always from page 1.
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
                if (is_japanese(v["title"]) or is_western(v["title"])
                        or not has_chinese(v["title"])):
                    continue
                if v["id"] not in seen:
                    seen[v["id"]] = v
                bucket.append(v["id"])
            if len(items) < 24:
                break
    list_ids = list(dict.fromkeys(hot_ids + new_ids))
    print("lists: hot=%d new=%d unique=%d (%.0fs)"
          % (len(hot_ids), len(new_ids), len(list_ids), time.time() - t0))

    def add_index_only(ids):
        # Every newly discovered id is stored at once (title/thumb/date,
        # no m3u8) so search covers it immediately; the video-page fetch
        # below fills in m3u8/author/views/tags.
        n = 0
        for vid in ids:
            if vid not in videos:
                base = seen[vid]
                videos[vid] = {"t": base["title"], "a": "", "d": "",
                               "v": 0, "th": base["thumb"],
                               "dt": base["date"], "m": "", "tg": [],
                               "ts": 0}
                n += 1
        return n

    added = add_index_only(list_ids)
    print("index-only added (lists): %d (total %d)"
          % (added, len(videos)))

    # --- Phase 1b: deep lists - systematic full-catalog coverage.
    # Works through /videos pages in order from a persisted cursor
    # (progress.json deep[sort]; -1 = that sort is finished). Bounded
    # per run (DEEP_LIST_PAGES / DEEP_LIST_SECONDS) so the m3u8 fills
    # still get time. Pages are fetched in parallel batches of 10; a
    # page returning <24 items ends its sort. A failed page is skipped
    # (its 24 videos may surface later via author expansion) rather
    # than stalling the crawl; 3 failures in a row stop the sort.
    deep_ids = []
    deep_t0 = time.time()
    deep_pages_done = 0
    for sort in ("hot", "new"):
        cur = int(deep.get(sort, 21) or 21)
        if cur < 0:
            continue
        if cur < 21:
            cur = 21
        finished = False
        fails = 0
        pages_this_sort = 0
        while pages_this_sort < DEEP_LIST_PAGES:
            if time.time() - t0 > 60 or time.time() - deep_t0 > DEEP_LIST_SECONDS:
                break
            batch = list(range(cur, cur + 10))[:DEEP_LIST_PAGES - pages_this_sort]
            if not batch:
                break

            def _fp(p, _s=sort):
                try:
                    html = fetch(SITE + "/videos?page=%d&type=%s" % (p, _s))
                    return p, parse_list(html)
                except Exception:
                    return p, None

            with ThreadPoolExecutor(max_workers=5) as ex:
                res = dict(ex.map(_fp, batch))
            broke = False
            for p in batch:
                items = res.get(p)
                pages_this_sort += 1
                deep_pages_done += 1
                if items is None:
                    fails += 1
                    cur = p + 1
                    if fails >= 3:
                        broke = True
                        break
                    continue
                fails = 0
                for v in items:
                    if (is_japanese(v["title"]) or is_western(v["title"])
                            or not has_chinese(v["title"])):
                        continue
                    if v["id"] not in seen:
                        seen[v["id"]] = v
                        deep_ids.append(v["id"])
                cur = p + 1
                if len(items) < 24:
                    finished = True
                    broke = True
                    break
            if broke:
                deep[sort] = -1 if finished else cur
                break
            deep[sort] = cur
        else:
            deep[sort] = cur
    added_deep = add_index_only(deep_ids)
    print("deep lists: %d pages, %d new ids (%d index-only added), "
          "deep cursors=%s (%.0fs)"
          % (deep_pages_done, len(deep_ids), added_deep, deep,
             time.time() - t0))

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
    fresh = [i for i in list_ids + deep_ids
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
            if (is_japanese(v["title"]) or is_western(v["title"])
                    or not has_chinese(v["title"])):
                continue
            if v["id"] not in seen:
                seen[v["id"]] = v
                fresh_ids.append(v["id"])
            elif v["id"] not in videos:
                fresh_ids.append(v["id"])
        author_ids[author] = fresh_ids
        author_new.extend(fresh_ids)
    # Author-catalog ids also become index-only entries at once.
    added_a = add_index_only(author_new)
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

    # --- No index cap: sharding holds the full catalog, nothing is
    # dropped for size. Warn if a shard grows past its soft cap.
    shard_counts = {}
    for vid in videos:
        s = shard_of(vid)
        shard_counts[s] = shard_counts.get(s, 0) + 1
    for s in sorted(shard_counts):
        if shard_counts[s] > SHARD_CAP:
            print("WARNING: shard %d has %d videos (> soft cap %d); "
                  "raise NUM_SHARDS" % (s, shard_counts[s], SHARD_CAP),
                  file=sys.stderr)
    if len(videos) > NUM_SHARDS * SHARD_CAP:
        print("WARNING: total %d > %d shards x %d cap; raise NUM_SHARDS"
              % (len(videos), NUM_SHARDS, SHARD_CAP), file=sys.stderr)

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
    lists_data = {
        "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "count": len(videos),
        "lists": {"hot": hot, "new": new, "month": month, "fav": fav},
        # 收藏最多: the source publishes no favorites count, so this list
        # is ranked by views (the closest popularity signal it exposes).
        "fav_ranked_by": "views",
    }

    # --- Write back: only shards whose content changed, plus lists.json
    # and progress.json (both small, every run). Stage the written files
    # with git add (the workflow only adds data.json, so the script
    # stages its own outputs for the workflow's commit step).
    os.makedirs(base_dir, exist_ok=True)
    written = []
    for i in range(NUM_SHARDS):
        shard_videos = {vid: v for vid, v in videos.items()
                        if shard_of(vid) == i}
        if shard_videos != loaded_shards.get(i, {}):
            tmp = shard_paths[i] + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"shard": i, "count": len(shard_videos),
                           "videos": shard_videos}, f,
                          ensure_ascii=False, separators=(",", ":"))
            os.replace(tmp, shard_paths[i])
            written.append(shard_paths[i])
            print("wrote shard %d (%d bytes, %d videos)"
                  % (i, os.path.getsize(shard_paths[i]), len(shard_videos)))
    tmp = lists_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(lists_data, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, lists_path)
    written.append(lists_path)
    tmp = progress_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"authors_done": sorted(authors_done), "deep": deep}, f,
                  ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, progress_path)
    written.append(progress_path)
    print("wrote lists.json (%d videos) + progress.json (authors_done=%d, "
          "deep=%s)" % (len(videos), len(authors_done), deep))

    # Migrate note: the legacy single data.json is NOT deleted (its
    # content now lives in shards). Deleting it would break the
    # workflow's `git add haose/data.json` (pathspec no longer matches),
    # and the workflow file cannot be changed via the API. The stale
    # data.json is harmless and serves as a fallback.
    if not TEST:
        repo_root = os.path.dirname(base_dir)
        rel = ["haose/" + os.path.basename(p) for p in written]
        r = subprocess.run(["git", "-C", repo_root, "add"] + rel,
                           capture_output=True, text=True)
        if r.returncode != 0:
            print("ERROR: git add failed: %s %s"
                  % (r.stdout, r.stderr), file=sys.stderr)
            return 1
        print("git add staged: %s" % " ".join(rel))
    print("wrote %d videos, %d with stream, %.0fs total"
          % (len(videos),
             sum(1 for v in videos.values() if v.get("m")),
             time.time() - t0))
    return 0


if __name__ == "__main__":
    sys.exit(main())
