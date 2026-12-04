#!/usr/bin/env python3
"""hstv static mirror fetcher — 91porn.plus -> hstv/data/videos.json.

Runs in GitHub Actions every 30 min (see .github/workflows/hstv-refresh.yml)
and can also run locally:  python3 hstv/fetch.py

- Fetches list pages (hot/new/month/faved/discussed, first few pages only),
  parses the JSON-LD ItemList, filters to domestic-only videos.
- For each video id, fetches the video page (default line + ?server=hd1
  "fast line") for a fresh signed m3u8 + author + duration + views.
  m3u8 URLs stay valid ~2h, so entries younger than 90 min are reused.
- Writes hstv/data/videos.json atomically. On total failure it exits 1
  WITHOUT touching the old file, so the site keeps serving the last good
  data. A near-empty result (<50 videos) is also treated as failure.
- No login, no ads, no VIP. Domestic-only filter mirrors the Worker.
"""
import json
import os
import re
import sys
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

UA = ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
      "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 "
      "Mobile/15E148 Safari/604.1")
SITE = "https://91porn.plus"
BASE = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(BASE, "data", "videos.json")

# (list key, source type= value, pages to fetch)
LISTS = [
    ("hot", "hot", 3),
    ("new", "new", 3),
    ("month", "month", 2),
    ("faved", "faved", 2),
    ("discussed", "discussed", 2),
]
PAGE_SIZE = 24
REUSE_MAX_AGE = 90 * 60          # reuse an m3u8 younger than 90 min
MAX_VIDEOS = 400
MIN_VIDEOS_OK = 50
WORKERS = 8

JP_ACTRESSES = "青木玲|大槻响|篠田ゆう|三上悠亜|深田咏美|河北彩花|明日花绮罗|波多野结衣|苍井空|吉泽明步|松岛枫|小泽玛利亚|泷泽萝拉|冲田杏梨|柚木提娜|樱井莉亚|上原亚衣|桃谷绘里香|桥本有菜|相泽南|佐佐木明希|北条麻妃|风间由美|白石茉莉奈|Julia|京香Julia|小岛南|石原莉奈|水卜樱|山岸逢花|岬奈奈美|七泽美亚|樱空桃|架乃由罗|伊藤舞雪|美谷朱里|森泽佳奈|新村朱里|岬爱奈|神宫寺奈绪|君岛美绪|白峰美羽|月野江翠|白鸟寿惠|佐佐木夏美|铃木心春|椎名空|佐仓绊|彩美旬果|星野娜美|蒂亚|梦乃爱华|小野夕子|成濑心美|希崎杰西卡|希岛爱理|希美真由|爱须心亚|纱仓真菜|宇都宫紫苑|安部未华子|古川伊织|天使萌|白石麻衣|松本一香|小仓由菜|三宫椿|河合明日菜|山手梨爱|石川澪|未步奈奈|庵姬|花宫来夏|美乃雀|本庄铃|枫花恋|凉森玲梦|藤森里穂|加藤桃香|樱井美优|香水纯|时田亚美|新井梨莉花|工藤拉拉|仓本堇|miru|miru坂道|本田岬|宫下玲奈|弥生美月|五条恋|天音真比奈|九野雏乃|宫西光|月云夜|白桃花|早坂姬|星宫一花|结城瑠美奈|乙白沙也加|小野六花|天川空|小野寺梨纱|深田结梨|新田由奈|小凑四叶|夏目响|月野里沙|樱井千寻|加藤惠美|桐谷茉莉|水城奈绪|小野寺梨纱|宫本留美|大桥未久|栗林里莉|前田香织|秋山祥子|川上奈奈美|白木优子|村上凉子|横山美雪|高岛恭子|立花里子|原千寻|长谷川美子|铃村爱里|加藤莉娜|大岛薰|白咲舞|真白希实|羽月希|美雪艾莉|结希真琴|早乙女露依|瑠川莉娜|水谷心音|星美梨香|长泽梓|希崎洁西卡|春菜花|樱田樱|白石凉|铃木里美|大桥优子|吉崎直绪|小仓奈奈|佐藤遥希|樱井步|真木今日子|风间由美|三宫里绪|真白爱梨|上原瑞穗|椎名由奈|仁科百华|星野来美|彩乃奈奈|麻生希|白鸟百合|桃乃木香奈|桥本香菜|明日见未来|结衣波多江|美竹铃|佐佐木玲|铃原爱蜜莉|高桥圣子|明日花绮罗|园田美樱|桥本梨菜|河北彩伽|深田惠美|三上悠亚|相泽南|樱空桃|枫花恋|凉森玲梦|山岸绮花|伊藤舞雪|美谷朱音|小野六花|月乃露娜|星宫一花|梓希|白桃|石川澪|未步奈奈|九野雏乃|天音麻比奈|樱井美优|时田亚美|新井梨莉花|工藤拉拉|仓本堇|本田岬|宫下玲奈|弥生美月|五条恋|天音真比奈|宫西光|月云夜|白桃花|早坂姬|结城瑠美奈|乙白沙也加|天川空|小野寺梨纱|深田结梨|新田由奈|小凑四叶|夏目响|月野里沙|樱井千寻|加藤惠美|桐谷茉莉|水城奈绪|宫本留美|大桥未久|栗林里莉|前田香织|秋山祥子|川上奈奈美|白木优子|村上凉子|横山美雪|高岛恭子|立花里子|原千寻|长谷川美子|铃村爱里|加藤莉娜|大岛薰|白咲舞|真白希实|羽月希|美雪艾莉|结希真琴|早乙女露依|瑠川莉娜|水谷心音|星美梨香|长泽梓|希崎洁西卡|春菜花|樱田樱|白石凉|铃木里美|大桥优子|吉崎直绪|小仓奈奈|佐藤遥希|樱井步|真木今日子|风间由美|三宫里绪|真白爱梨|上原瑞穗|椎名由奈|仁科百华|星野来美|彩乃奈奈|麻生希|白鸟百合|桃乃木香奈|桥本香菜|明日见未来|结衣波多江|美竹铃|佐佐木玲|铃原爱蜜莉|高桥圣子|园田美樱|桥本梨菜|河北彩伽|深田惠美"


def fetch_text(url, tries=2, delay=0.8):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/html"})
            with urllib.request.urlopen(req, timeout=30) as r:
                if r.status != 200:
                    raise ValueError("HTTP %d" % r.status)
                return r.read().decode("utf-8", "ignore")
        except Exception as e:
            last = e
            if i + 1 < tries:
                time.sleep(delay)
    raise last


def extract_id(url):
    m = re.search(r"/video/([A-Za-z0-9_-]+)", url or "")
    return m.group(1) if m else None


def is_japanese(title):
    t = title or ""
    if re.search(r"[\u3040-\u309F\u30A0-\u30FF]", t):
        return True
    if re.search(r"[A-Za-z]{2,}[-\s]?\d{3,}", t):
        return True
    if re.search(r"日本|日系|女优|日本AV|东京|大阪|名古屋|AV女优", t):
        return True
    if re.search(r"骑兵|步兵", t):
        return True
    if JP_ACTRESSES and re.search(JP_ACTRESSES, t):
        return True
    return False


def is_western(title):
    t = title or ""
    if "欧美" in t:
        return True
    if re.search(r"梅兰妮|梦露|Monroe|Riley Reid|Mia Khalifa|Lisa Ann|Brandi Love|Angela White|Abella Danger|Stoya|Tori Black", t):
        return True
    return False


def is_domestic(title, author=""):
    if is_japanese(title) or is_western(title):
        return False
    a = author or ""
    if "欧美" in a or re.search(r"[\u3040-\u309F\u30A0-\u30FF]", a):
        return False
    return True


def fmt_dur(iso):
    m = re.match(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", iso or "")
    if not m:
        return "", 0
    h, mi, s = int(m.group(1) or 0), int(m.group(2) or 0), int(m.group(3) or 0)
    sec = h * 3600 + mi * 60 + s
    if not sec:
        return "", 0
    if h:
        return "%02d:%02d:%02d" % (h, mi, s), sec
    return "%02d:%02d" % (mi, s), sec


def parse_list(html):
    m = re.search(r'<script type="application/ld\+json" id="json-ld-(?:video|search)-list">(.*?)</script>', html, re.S)
    if not m:
        return []
    try:
        data = json.loads(m.group(1))
    except Exception:
        return []
    graph = data.get("@graph") or []
    lst = next((g for g in graph if g.get("@type") == "ItemList"), None)
    if not lst or not isinstance(lst.get("itemListElement"), list):
        return []
    out = []
    for el in lst["itemListElement"]:
        it = el.get("item") or {}
        vid = extract_id(it.get("url") or "")
        if not vid:
            continue
        title = it.get("name") or ""
        if not is_domestic(title):
            continue
        out.append({
            "id": vid,
            "title": title,
            "thumb": it.get("thumbnailUrl") or "",
            "date": (it.get("uploadDate") or "")[:10],
        })
    return out


def fetch_video(vid):
    """Return video details dict or None. Fetches default + hd1 (fast line)."""
    def one(server):
        url = SITE + "/video/" + vid + ("?server=" + server if server else "")
        html = fetch_text(url)
        m = re.search(r'"contentUrl"\s*:\s*"([^"]+\.m3u8[^"]*)"', html)
        return (html, m.group(1) if m else None)
    try:
        html, m3u8_free = one("")
        if not m3u8_free:
            return None
        try:
            _, m3u8_fast = one("hd1")
        except Exception:
            m3u8_fast = None
        title_m = re.search(r'<meta property="og:title" content="([^"]+)"', html)
        thumb_m = re.search(r'<meta property="og:image" content="([^"]+)"', html)
        dur_m = re.search(r'"duration"\s*:\s*"([^"]+)"', html)
        au_m = re.search(r'"author"\s*:\s*\{\s*"@type"\s*:\s*"Person"\s*,\s*"name"\s*:\s*"([^"]+)"', html)
        views_m = re.search(r'userInteractionCount":(\d+)', html)
        date_m = re.search(r'"uploadDate"\s*:\s*"([^"]+)"', html)
        title = title_m.group(1).split(" | ")[0] if title_m else vid
        author = au_m.group(1) if au_m else ""
        if not is_domestic(title, author):
            return None
        dur_s, dur_sec = fmt_dur(dur_m.group(1) if dur_m else "")
        return {
            "id": vid,
            "title": title,
            "author": author,
            "thumb": thumb_m.group(1) if thumb_m else "",
            "dur": dur_s,
            "dur_sec": dur_sec,
            "views": int(views_m.group(1)) if views_m else 0,
            "date": (date_m.group(1) or "")[:10] if date_m else "",
            "m3u8": m3u8_fast or m3u8_free,
            "m3u8_free": m3u8_free,
            "fetched_at": int(time.time()),
        }
    except Exception as e:
        print("  video %s failed: %s" % (vid, e), file=sys.stderr)
        return None


def load_old():
    try:
        with open(DATA_PATH, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d.get("videos"), dict) and d["videos"]:
            return d
    except Exception:
        pass
    return {"videos": {}, "lists": {}}


def main():
    old = load_old()
    old_videos = old.get("videos") or {}
    now = int(time.time())
    lists = {}
    seen = {}
    list_errors = []
    for key, typ, pages in LISTS:
        ids = []
        for page in range(1, pages + 1):
            url = "%s/videos?page=%d&type=%s" % (SITE, page, typ)
            try:
                html = fetch_text(url)
            except Exception as e:
                print("list %s p%d failed: %s" % (key, page, e), file=sys.stderr)
                list_errors.append((key, page, str(e)))
                continue
            for v in parse_list(html):
                if v["id"] not in ids:
                    ids.append(v["id"])
                if v["id"] not in seen:
                    seen[v["id"]] = v
            if len(ids) >= pages * PAGE_SIZE:
                pass
        lists[key] = ids
        print("list %-9s %d videos" % (key, len(ids)))
    if not seen:
        print("FATAL: all list fetches failed", file=sys.stderr)
        return 1
    # Decide which video pages to (re)fetch: new ids, or m3u8 older than 90 min.
    to_fetch = []
    reused = 0
    videos = {}
    for vid, base in seen.items():
        prev = old_videos.get(vid)
        if prev and prev.get("m3u8") and (now - int(prev.get("fetched_at") or 0)) < REUSE_MAX_AGE:
            merged = dict(prev)
            merged.update({k: v for k, v in base.items() if v})
            videos[vid] = merged
            reused += 1
        else:
            to_fetch.append(vid)
    print("reuse %d fresh, fetch %d video pages" % (reused, len(to_fetch)))
    fetched = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(fetch_video, vid): vid for vid in to_fetch}
        for fut in as_completed(futs):
            vid = futs[fut]
            try:
                v = fut.result()
            except Exception as e:
                print("  video %s error: %s" % (vid, e), file=sys.stderr)
                continue
            if not v:
                continue
            base = seen.get(vid) or {}
            merged = dict(base)
            merged.update(v)
            videos[vid] = merged
            fetched += 1
    # Keep only videos present in at least one current list.
    in_lists = set()
    for ids in lists.values():
        in_lists.update(ids)
    videos = {vid: v for vid, v in videos.items() if vid in in_lists}
    # Cap size: prefer videos in hot/new first.
    if len(videos) > MAX_VIDEOS:
        keep = set()
        for key in ("hot", "new", "month", "faved", "discussed"):
            keep.update(lists.get(key, [])[:100])
        videos = {vid: v for vid, v in videos.items() if vid in keep}
        for key in lists:
            lists[key] = [vid for vid in lists[key] if vid in videos]
    total = len(videos)
    print("total videos: %d (fetched %d new/fresh)" % (total, fetched))
    if total < MIN_VIDEOS_OK:
        print("FATAL: only %d videos, refusing to overwrite (min %d)" % (total, MIN_VIDEOS_OK), file=sys.stderr)
        return 1
    out = {
        "updated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": SITE,
        "lists": lists,
        "videos": videos,
    }
    os.makedirs(os.path.dirname(DATA_PATH), exist_ok=True)
    tmp = DATA_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, DATA_PATH)
    print("wrote %s (%d bytes)" % (DATA_PATH, os.path.getsize(DATA_PATH)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
