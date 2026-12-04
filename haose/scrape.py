#!/usr/bin/env python3
"""haose mirror scraper: 91porn.plus -> static JSON for GitHub Pages.

Phases:
  1. Lists: hot + new, LIST_PAGES each (24 videos/page).
  2. Video pages for the list ids -> m3u8 (hd1/VIP line), author,
     duration, views, tags (from <meta name="keywords">).
  3. Author expansion: every distinct author found gets their full
     catalog via /search?keywords=user_<author> (all pages, until a
     page returns <24 items). New ids are fetched the same way.
  4. Domestic-only filter throughout (kana / AV codes / keywords /
     actress list / western names, same as before).

Video pages are ~1.1MB of SSR HTML; the runner fetches ~12 pages/s
(measured 2026-12-05: the 91-video run took 8s on GitHub Actions),
so a few thousand fetches fit easily in the 15-min workflow timeout.
The VM is ~10x slower - local test runs should use the HAOSE_TEST=1
mode (small subset) and let the workflow build the full index.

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
LIST_PAGES = 5          # pages per sort (hot + new), 24 videos each
AUTHOR_MAX_PAGES = 8    # search pages per author (24 videos each)
MAX_VIDEO_FETCHES = 6500
WORKERS = 10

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


def fetch_author_pages(author):
    """All search pages for one author (user_<author>). Returns
    [{id,title,thumb,date}] in source order (newest first)."""
    out = []
    q = urllib.parse.quote("user_" + author, safe="")
    for page in range(1, AUTHOR_MAX_PAGES + 1):
        try:
            html = fetch(SITE + "/search?keywords=%s&page=%d" % (q, page))
        except Exception as e:
            print("  author %s p%d failed: %s" % (author, page, e),
                  file=sys.stderr)
            break
        items = parse_list(html)
        if not items:
            break
        out.extend(items)
        if len(items) < 24:
            break
    return out


def main():
    out_path = os.environ.get(
        "HAOSE_OUT",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "data.json"))
    old_count = 0
    try:
        with open(out_path, encoding="utf-8") as f:
            old_count = len(json.load(f).get("videos", {}))
    except Exception:
        pass
    now = datetime.now(timezone.utc)
    t0 = time.time()

    # Phase 1: lists (hot + new).
    hot_ids, new_ids = [], []
    seen = {}
    for sort, bucket in (("hot", hot_ids), ("new", new_ids)):
        for page in range(1, LIST_PAGES + 1):
            try:
                html = fetch(SITE + "/videos?page=%d&type=%s" % (page, sort))
            except Exception as e:
                print("list %s p%d failed: %s" % (sort, page, e),
                      file=sys.stderr)
                continue
            for v in parse_list(html):
                if is_japanese(v["title"]) or is_western(v["title"]):
                    continue
                if v["id"] not in seen:
                    seen[v["id"]] = v
                bucket.append(v["id"])
    list_ids = list(dict.fromkeys(hot_ids + new_ids))
    print("lists: hot=%d new=%d unique=%d (%.0fs)"
          % (len(hot_ids), len(new_ids), len(list_ids), time.time() - t0))

    # Phase 2: video pages for the list ids -> authors + tags + streams.
    videos = {}

    def add_video(vid, meta):
        if not meta or is_bad_author(meta["a"]):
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
        }

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for vid, meta in zip(list_ids, ex.map(fetch_video, list_ids)):
            add_video(vid, meta)
    print("phase2: %d videos with stream (%.0fs)"
          % (len(videos), time.time() - t0))

    # Phase 3: author expansion - full catalog per distinct author.
    from collections import Counter
    acount = Counter(v["a"] for v in videos.values() if v["a"])
    authors = [a for a, _ in acount.most_common()]
    for a in FORCE_AUTHORS:
        if a and a not in authors:
            authors.append(a)
    if LIMIT_AUTHORS:
        authors = authors[:LIMIT_AUTHORS]
    print("authors to expand: %d" % len(authors))

    author_ids = {}   # author -> [ids in source order]
    empty_authors = []

    def _expand(author):
        return author, fetch_author_pages(author)

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        expanded = list(ex.map(_expand, authors))
    for author, items in expanded:
        if not items:
            empty_authors.append(author)
        fresh = []
        for v in items:
            if is_japanese(v["title"]) or is_western(v["title"]):
                continue
            if v["id"] not in seen:
                seen[v["id"]] = v
                fresh.append(v["id"])
            elif v["id"] not in videos:
                fresh.append(v["id"])
        author_ids[author] = fresh
    print("phase3: %d new ids from author catalogs (%.0fs)"
          % (sum(len(x) for x in author_ids.values()), time.time() - t0))
    if empty_authors:
        print("phase3: %d authors returned 0 items: %s"
              % (len(empty_authors), ",".join(empty_authors)[:300]))

    # Phase 4: video pages for the new author-catalog ids.
    # Priority authors get their FULL catalog first; the rest share
    # the remaining budget round-robin (1st video of each author, then
    # 2nd, ...) so every author gets a fair share and small catalogs
    # complete fully, instead of a few giants starving everyone else.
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
    budget = MAX_VIDEO_FETCHES - len(videos)
    todo = (prio_ids + ordered)[:max(0, budget)]
    print("phase4: fetching %d author-catalog videos "
          "(priority %d + round-robin, budget %d)"
          % (len(todo), len(prio_ids), budget))
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for vid, meta in zip(todo, ex.map(fetch_video, todo)):
            if not meta or is_bad_author(meta["a"]):
                continue
            base = seen.get(vid)
            if not base:
                continue
            videos[vid] = {
                "t": base["title"],
                "a": meta["a"],
                "d": meta["d"],
                "v": meta["v"],
                "th": base["thumb"],
                "dt": base["date"],
                "m": meta["m"],
                "tg": meta.get("tg", []),
            }
    print("total videos with stream: %d / %d ids (%.0fs)"
          % (len(videos), len(seen), time.time() - t0))

    if len(videos) < 10:
        print("ERROR: too few videos, refusing to write", file=sys.stderr)
        return 1
    if old_count and len(videos) < old_count // 2:
        print("ERROR: new index %d < half of old %d, refusing to write"
              % (len(videos), old_count), file=sys.stderr)
        return 1

    hot = [i for i in hot_ids if i in videos]
    new = [i for i in new_ids if i in videos]
    month_prefix = now.strftime("%Y-%m")
    month = sorted(
        (i for i, v in videos.items() if v["dt"].startswith(month_prefix)),
        key=lambda i: videos[i]["v"], reverse=True)
    fav = sorted(videos, key=lambda i: videos[i]["v"], reverse=True)
    data = {
        "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "count": len(videos),
        "videos": videos,
        "lists": {"hot": hot, "new": new, "month": month, "fav": fav},
        # 收藏最多: the source publishes no favorites count, so this list
        # is ranked by views (the closest popularity signal it exposes).
        "fav_ranked_by": "views",
    }
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, out_path)
    print("wrote %s (%d bytes, %d videos, %.0fs total)"
          % (out_path, os.path.getsize(out_path), len(videos),
             time.time() - t0))
    return 0


if __name__ == "__main__":
    sys.exit(main())
