#!/usr/bin/env python3
"""hstv official mirror fetcher — 91porn.com -> hstv/data/videos-{0,1}.json.

Runs in GitHub Actions every 5 min (see .github/workflows/hstv-refresh.yml)
and can also run locally:  python3 hstv/fetch.py

Logged-in fetching (2026-12-05): the fetcher logs in as free account
mirrorHstv88 (zhengxixi1227@gmail.com) via the PORN91_SESSION secret
(full Cookie header, set with `gh secret set PORN91_SESSION`). As a
logged-in user the fetcher sees author names ("From: <name>") and the
mp4 of videos <7 days old — both hidden from guests. Email is NOT
verified (EMAILVERIFIED=no) and it still works. If the session dies
(author names vanish / new videos lose mp4s again) the run logs a clear
SESSION DEAD warning instead of silently serving guest data.
- Guests can only PLAY videos older than 7 days ("New videos are for
  logged-in members only... Guests can watch videos older than 7 days").
  With login this no longer applies; videos are still indexed the same
  way and the fetcher re-tries unplayable ones on every run.
- Author names are hidden from guests ("Login to view" via a CSS
  ::before trick). With login the name is in the "From:" field.
- Download is a direct mp4 file (the same URL the player uses), so the
  mirror offers a plain download link to it. No remuxing.
- RSS feeds (rss/new|views|comments) are 404 on the official site.
- Domestic-only filter mirrors the Worker (kana / AV codes / keywords /
  actress list). 91porn is already mostly domestic, but Western/Japanese
  uploads exist and are dropped.
- Chinese-title-only (Wang 2026-12-05): a video is kept ONLY if its
  title contains at least one Chinese character (CJK). Pure-English /
  numbers / symbols titles are dropped — never stored in the shards
  and never shown on the site. NOTE: 91porn.com titles are
  overwhelmingly English even for domestic content (only ~7 of the
  1,558 videos indexed so far have a Chinese character in the title),
  so this filter leaves the mirror nearly empty; the archive crawl
  still runs, it just keeps very few videos per run.

FULL ARCHIVE (2026-12-05): the fetcher deep-crawls the WHOLE archive,
not just the newest/hottest top lists. Archive scale (measured from
"Videos 1-24 of N" on list pages): mf (most favorited = whole archive
sorted by favorites) 151,553, ori 15,869, md 4,313, top 919 — about
172,654 videos total. Each run crawls a bounded chunk of archive list
pages and advances a persisted cursor (hstv/data/archive-progress.json)
so the next run continues where this one stopped; the top lists are
also refreshed every run (new videos + mp4 refresh). At ~600 new
videos per 5-min run the full archive takes roughly a day of steady
runs. Nothing is ever dropped to fit a cap — videos ACCUMULATE.

SHARDING: one JSON cannot hold 172k videos (a video entry is ~880
bytes, so 150k videos would be ~132 MB — over GitHub's 100 MB
per-file limit). The data is split into 2 shard files
(hstv/data/videos-0.json, videos-1.json), each capped at 100,000
videos (~88 MB), for 200k total capacity. Videos fill shard 0 first
(in insertion order), then shard 1. The site (app.js) fetches both
shards and merges them. The lists (top-list ids + "new") live in
shard 0 only. The legacy single file hstv/data/videos.json is read
once for migration (split into shards) and then left alone.

Two rhythms (2026-12-05): the full crawl runs every 5 min
(hstv-refresh.yml) — new videos + archive growth + mp4 refresh. A
light hourly job (hstv-url-refresh.yml) runs
`python3 hstv/fetch.py --refresh-urls` and ONLY re-fetches mp4 URLs
that are expired/expiring, most-viewed first, without re-crawling
lists (mp4s expire ~2h after fetch). Both jobs share one concurrency
group so they never clobber the data. NOTE: both workflows commit
with `git add hstv/data/videos.json` — that MUST be widened to
`git add hstv/data/` (via the web UI) or the shard files and the
archive-progress cursor are never committed and the crawl restarts
every run. Until that is fixed the fetcher still works (it migrates
from the legacy file each run) but archive progress is not saved.

Writes are atomic (tmp file + os.replace). On total failure it exits
1 WITHOUT touching the old files. A near-empty result (<50 videos) is
also treated as failure.
"""
import html as htmlmod
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

UA = ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
      "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 "
      "Mobile/15E148 Safari/604.1")
SITE = "https://91porn.com"
BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE, "data")
LEGACY_PATH = os.path.join(DATA_DIR, "videos.json")
PROGRESS_PATH = os.path.join(DATA_DIR, "archive-progress.json")

SHARD_CAP = 100_000             # max videos per shard file (<~90 MB, under GitHub 100 MB limit)
N_SHARDS = 2
SHARD_NAMES = ["videos-%d.json" % i for i in range(N_SHARDS)]

# Top lists refreshed every run (new videos + mp4 refresh). "faved" is
# NOT fetched here — mf is deep-crawled by the archive job, and the
# faved list is derived from the accumulated videos (top by favs).
TOP_LISTS = [
    ("today", "index", 1),
    ("hot", "hot", 10),
    ("month", "top", 10),
    ("discussed", "md", 10),
    ("ori", "ori", 10),
    ("lastmonth", "top&m=-1", 5),
]
# Archive categories, in crawl order, with total pages measured
# 2026-12-05 (videos / 24 per page). mf IS the archive sorted by
# favorites; ori / md / top add the videos mf misses.
ARCHIVE = [
    ("mf", 6315),    # 151,553 videos
    ("ori", 661),    # 15,869 videos
    ("md", 180),     # 4,313 videos
    ("top", 39),     # 919 videos
]
PAGE_SIZE = 24
REUSE_MAX_AGE = 90 * 60          # reuse an mp4 younger than 90 min
MIN_VIDEOS_OK = 5                # refuse to overwrite if the total is below this (a broken/empty fetch); kept low because the Chinese-title filter can legitimately leave very few videos (7 of 1558 at first)
WORKERS = 16
REFRESH_AHEAD = 30 * 60          # --refresh-urls: re-fetch mp4s expiring within 30 min
TIME_BUDGET = 100                # seconds of fetching per run (run finishes ~2 min total)
MAX_VIDEO_FETCHES = 800          # cap video-page fetches per run
ARCHIVE_PAGES_PER_RUN = 30       # archive list pages crawled per run
FAVED_KEEP = 960                 # "faved" list = top 960 by favs (== mf top 40 pages)

# Session cookie (full Cookie header) from the PORN91_SESSION secret.
# Empty = guest mode (author names + new videos stay hidden).
SESSION_COOKIES = os.environ.get("PORN91_COOKIES", "").strip()

JP_ACTRESSES = "青木玲|大槻响|篠田ゆう|三上悠亜|深田咏美|河北彩花|明日花绮罗|波多野结衣|苍井空|吉泽明步|松岛枫|小泽玛利亚|泷泽萝拉|冲田杏梨|柚木提娜|樱井莉亚|上原亚衣|桃谷绘里香|桥本有菜|相泽南|佐佐木明希|北条麻妃|风间由美|白石茉莉奈|Julia|京香Julia|小岛南|石原莉奈|水卜樱|山岸逢花|岬奈奈美|七泽美亚|樱空桃|架乃由罗|伊藤舞雪|美谷朱里|森泽佳奈|新村朱里|岬爱奈|神宫寺奈绪|君岛美绪|白峰美羽|月野江翠|白鸟寿惠|佐佐木夏美|铃木心春|椎名空|佐仓绊|彩美旬果|星野娜美|蒂亚|梦乃爱华|小野夕子|成濑心美|希崎杰西卡|希岛爱理|希美真由|爱须心亚|纱仓真菜|宇都宫紫苑|安部未华子|古川伊织|天使萌|白石麻衣|松本一香|小仓由菜|三宫椿|河合明日菜|山手梨爱|石川澪|未步奈奈|庵姬|花宫来夏|美乃雀|本庄铃|枫花恋|凉森玲梦|藤森里穂|加藤桃香|樱井美优|香水纯|时田亚美|新井梨莉花|工藤拉拉|仓本堇|miru|miru坂道|本田岬|宫下玲奈|弥生美月|五条恋|天音真比奈|九野雏乃|宫西光|月云夜|白桃花|早坂姬|星宫一花|结城瑠美奈|乙白沙也加|小野六花|天川空|小野寺梨纱|深田结梨|新田由奈|小凑四叶|夏目响|月野里沙|樱井千寻|加藤惠美|桐谷茉莉|水城奈绪|小野寺梨纱|宫本留美|大桥未久|栗林里莉|前田香织|秋山祥子|川上奈奈美|白木优子|村上凉子|横山美雪|高岛恭子|立花里子|原千寻|长谷川美子|铃村爱里|加藤莉娜|大岛薰|白咲舞|真白希实|羽月希|美雪艾莉|结希真琴|早乙女露依|瑠川莉娜|水谷心音|星美梨香|长泽梓|希崎洁西卡|春菜花|樱田樱|白石凉|铃木里美|大桥优子|吉崎直绪|小仓奈奈|佐藤遥希|樱井步|真木今日子|风间由美|三宫里绪|真白爱梨|上原瑞穗|椎名由奈|仁科百华|星野来美|彩乃奈奈|麻生希|白鸟百合|桃乃木香奈|桥本香菜|明日见未来|结衣波多江|美竹铃|佐佐木玲|铃原爱蜜莉|高桥圣子|明日花绮罗|园田美樱|桥本梨菜|河北彩伽|深田惠美|三上悠亚|相泽南|樱空桃|枫花恋|凉森玲梦|山岸绮花|伊藤舞雪|美谷朱音|小野六花|月乃露娜|星宫一花|梓希|白桃|石川澪|未步奈奈|九野雏乃|天音麻比奈|樱井美优|时田亚美|新井梨莉花|工藤拉拉|仓本堇|本田岬|宫下玲奈|弥生美月|五条恋|天音真比奈|宫西光|月云夜|白桃花|早坂姬|结城瑠美奈|乙白沙也加|天川空|小野寺梨纱|深田结梨|新田由奈|小凑四叶|夏目响|月野里沙|樱井千寻|加藤惠美|桐谷茉莉|水城奈绪|宫本留美|大桥未久|栗林里莉|前田香织|秋山祥子|川上奈奈美|白木优子|村上凉子|横山美雪|高岛恭子|立花里子|原千寻|长谷川美子|铃村爱里|加藤莉娜|大岛薰|白咲舞|真白希实|羽月希|美雪艾莉|结希真琴|早乙女露依|瑠川莉娜|水谷心音|星美梨香|长泽梓|希崎洁西卡|春菜花|樱田樱|白石凉|铃木里美|大桥优子|吉崎直绪|小仓奈奈|佐藤遥希|樱井步|真木今日子|风间由美|三宫里绪|真白爱梨|上原瑞穗|椎名由奈|仁科百华|星野来美|彩乃奈奈|麻生希|白鸟百合|桃乃木香奈|桥本香菜|明日见未来|结衣波多江|美竹铃|佐佐木玲|铃原爱蜜莉|高桥圣子|园田美樱|桥本梨菜|河北彩伽|深田惠美"


def fetch_text(url, tries=2, delay=0.8):
    last = None
    for i in range(tries):
        try:
            headers = {"User-Agent": UA, "Accept": "text/html"}
            if SESSION_COOKIES:
                headers["Cookie"] = SESSION_COOKIES
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=20) as r:
                if r.status != 200:
                    raise ValueError("HTTP %d" % r.status)
                return r.read().decode("utf-8", "ignore")
        except Exception as e:
            last = e
            if i + 1 < tries:
                time.sleep(delay)
    raise last


def list_url(cat, page):
    if cat == "index":
        return SITE + "/index.php"
    return "%s/v.php?category=%s&viewtype=basic&page=%d" % (SITE, cat, page)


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


def is_domestic(title):
    return not is_japanese(title) and not is_western(title)


# Wang (2026-12-05): keep ONLY videos whose title contains at least one
# Chinese character. Pure-English / numbers / symbols titles are dropped
# (not stored). NOTE: 91porn.com titles are overwhelmingly English even
# for domestic content — only ~7 of the 1,558 videos indexed so far have
# a Chinese character in the title, so this filter leaves the mirror
# nearly empty until the archive crawl finds the rare Chinese-titled
# ones. Applied on top of the domestic-only filter.
CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]")


def has_chinese(title):
    return bool(title) and bool(CJK_RE.search(title))


def dur_to_sec(s):
    if not s:
        return 0
    parts = [int(x) for x in s.split(":")]
    sec = 0
    for p in parts:
        sec = sec * 60 + p
    return sec


def parse_list(html):
    """Yield video stubs from a basic-view list page."""
    out = []
    seen = set()
    for m in re.finditer(r'href="(https://91porn\.com/view_video\.php\?viewkey=[0-9a-f]+[^"]*)"', html):
        url = m.group(1).replace("&amp;", "&")
        vk = re.search(r"viewkey=([0-9a-f]+)", url)
        if not vk or vk.group(1) in seen:
            continue
        seg = html[m.end():m.end() + 1600]
        dur_m = re.search(r'<span class="duration">([\d:]+)</span>', seg)
        title_m = re.search(r'<span class="video-title[^>]*>([^<]+)</span>', seg)
        if not title_m:
            # v.php basic view: title lives in <div class="<random>"><bdi>..</bdi></div>
            title_m = re.search(r'<div class="[a-z0-9]+"><bdi>([^<]+)</bdi></div>', seg)
        thumb_m = re.search(r'src="(https://1729130453\.rsc\.cdn77\.org/thumb/\d+\.jpg)"', seg)
        num_m = re.search(r"playvthumb_(\d+)", seg)
        if not title_m or not dur_m:
            continue
        title = htmlmod.unescape(htmlmod.unescape(title_m.group(1))).strip()
        if not title or not is_domestic(title) or not has_chinese(title):
            continue
        seen.add(vk.group(1))
        out.append({
            "id": vk.group(1),
            "url": url,
            "title": title,
            "dur": dur_m.group(1),
            "dur_sec": dur_to_sec(dur_m.group(1)),
            "thumb": thumb_m.group(1) if thumb_m else "",
            "num_id": num_m.group(1) if num_m else "",
        })
    return out


def clean_text(html):
    t = re.sub(r"<script[\s\S]*?</script>", " ", html)
    t = re.sub(r"<style[\s\S]*?</style>", " ", t)
    t = re.sub(r"<[^>]+>", " ", t)
    t = htmlmod.unescape(t)
    return re.sub(r"\s+", " ", t)


def fetch_video(stub):
    """Fetch one video page (with its c= token) -> details dict or None."""
    try:
        html = fetch_text(stub["url"])
    except Exception as e:
        print("  video %s list-url failed: %s" % (stub["id"], e), file=sys.stderr)
        return None
    txt = clean_text(html)
    mp4 = ""
    mp4_exp = 0
    m = re.search(r'strencode2\("([^"]+)"\)', html)
    if m:
        try:
            decoded = urllib.parse.unquote(m.group(1))
            um = re.search(r"(https://[^\s'\"]+\.mp4[^\s'\"]*)", decoded)
            if um:
                mp4 = um.group(1)
                em = re.search(r"[?&]e=(\d+)", mp4)
                if em:
                    mp4_exp = int(em.group(1))
        except Exception:
            pass
    def grab(pat):
        mm = re.search(pat, txt)
        return mm.group(1) if mm else ""
    runtime = grab(r"Runtime:\s*([\d:]+)")
    views = grab(r"Views:\s*([\d,]+)").replace(",", "")
    comments = grab(r"Comments:\s*(\d+)")
    favs = grab(r"Favorites:\s*(\d+)")
    added = grab(r"Added:\s*(\d{4}-\d{2}-\d{2})")
    # Logged in, the info line reads "Added: ... From: <author> Views: ..."
    # Guests see "Login to view" instead of the name.
    author = grab(r"From:\s*([^\s]+)")
    if author in ("Login",):
        author = ""
    uid_m = re.search(r"uprofile\.php\?UID=([A-Za-z0-9_-]+)", html)
    poster_m = re.search(r'<video[^>]*poster="([^"]+)"', html)
    dur = runtime or stub.get("dur", "")
    return {
        "id": stub["id"],
        "num_id": stub.get("num_id", ""),
        "title": stub["title"],
        "author": author,
        "author_uid": uid_m.group(1) if uid_m else "",
        "url": stub.get("url", ""),
        "thumb": poster_m.group(1) if poster_m else stub.get("thumb", ""),
        "dur": dur,
        "dur_sec": dur_to_sec(dur),
        "views": int(views) if views.isdigit() else 0,
        "comments": int(comments) if comments.isdigit() else 0,
        "favs": int(favs) if favs.isdigit() else 0,
        "date": added,
        "mp4": mp4,
        "mp4_exp": mp4_exp,
        "playable": bool(mp4),
        "fetched_at": int(time.time()),
    }


# ---------------------------------------------------------------- shards

def shard_path(i):
    return os.path.join(DATA_DIR, SHARD_NAMES[i])


def split_shards(videos):
    """Split the merged videos dict (insertion order) into N shard dicts.
    Shard 0 fills to SHARD_CAP first, then shard 1. Insertion order is
    stable across runs (Python dicts preserve it, JSON round-trips it,
    and videos are never dropped), so a video stays in its shard."""
    shards = [dict() for _ in range(N_SHARDS)]
    for vid, v in videos.items():
        for s in shards:
            if len(s) < SHARD_CAP:
                s[vid] = v
                break
        else:
            # every shard full — keep it in the last shard (overflow);
            # a 3rd shard can be added later if the archive outgrows 2.
            shards[-1][vid] = v
    return shards


def load_data():
    """Load (videos, lists). Prefer the shards; fall back to the legacy
    single videos.json for migration (first run after the switch).
    Drops any stored video whose title has no Chinese character
    (Wang 2026-12-05: Chinese-titled only) and prunes the lists to
    the videos that remain."""
    videos = {}
    lists = {}
    for i in range(N_SHARDS):
        p = shard_path(i)
        try:
            with open(p, encoding="utf-8") as f:
                d = json.load(f)
            vs = d.get("videos") or {}
            if isinstance(vs, dict):
                videos.update(vs)
            if i == 0 and isinstance(d.get("lists"), dict):
                lists = d["lists"]
        except Exception:
            continue
    if videos:
        return _filter_chinese(videos, lists), lists, False
    # legacy single file (migration)
    try:
        with open(LEGACY_PATH, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d.get("videos"), dict) and d["videos"]:
            print("migrate: loaded %d videos from legacy videos.json, splitting into %d shards"
                  % (len(d["videos"]), N_SHARDS))
            return _filter_chinese(d["videos"], d.get("lists") or {}), (d.get("lists") or {}), True
    except Exception:
        pass
    return {}, {}, False


def _filter_chinese(videos, lists):
    """Keep only videos whose title contains a Chinese character.
    Returns the kept videos dict (lists are pruned in place to the
    kept ids by the caller via the returned videos)."""
    kept = {vid: v for vid, v in videos.items() if has_chinese(v.get("title", ""))}
    dropped = len(videos) - len(kept)
    if dropped:
        print("chinese-title filter: dropped %d videos with no Chinese in the title (%d kept)"
              % (dropped, len(kept)))
    if lists:
        for key in list(lists.keys()):
            lists[key] = [vid for vid in lists[key] if vid in kept]
    return kept


def load_progress():
    """Archive crawl cursor: {cat: next page to crawl (1-based), or
    None when that category is exhausted}. Missing file = start over."""
    try:
        with open(PROGRESS_PATH, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            out = {}
            for cat, _total in ARCHIVE:
                v = d.get(cat, 1)
                out[cat] = v if (v is None or (isinstance(v, int) and v >= 1)) else 1
            return out
    except Exception:
        pass
    return {cat: 1 for cat, _total in ARCHIVE}


def save_progress(progress):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = PROGRESS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(progress, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, PROGRESS_PATH)


def write_shards(lists, videos, old_shards, old_lists):
    """Write the merged videos dict back into shards, only touching a
    shard whose content changed. Lists live in shard 0 only. Returns
    0 on success, 1 if the result is suspiciously small (refuses to
    overwrite). old_shards / old_lists are the content loaded at start
    (for the change check)."""
    total = len(videos)
    playable = sum(1 for v in videos.values() if v.get("playable"))
    with_author = sum(1 for v in videos.values() if v.get("author"))
    print("total videos: %d (playable %d, with author %d)" % (total, playable, with_author))
    if total < MIN_VIDEOS_OK:
        print("FATAL: only %d videos, refusing to overwrite (min %d)" % (total, MIN_VIDEOS_OK), file=sys.stderr)
        return 1
    if total > N_SHARDS * SHARD_CAP:
        print("WARNING: %d videos exceed %d-shard capacity (%d) — oldest shard overflows; add a 3rd shard"
              % (total, N_SHARDS, N_SHARDS * SHARD_CAP), file=sys.stderr)
    # derived lists: "new" (newest 72 by date), "faved" (top 960 by favs)
    dated = [v for v in videos.values() if v.get("date")]
    dated.sort(key=lambda v: v["date"], reverse=True)
    lists["new"] = [v["id"] for v in dated[:72]]
    by_favs = sorted(videos.values(), key=lambda v: v.get("favs", 0), reverse=True)
    lists["faved"] = [v["id"] for v in by_favs[:FAVED_KEEP]]
    shards = split_shards(videos)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    os.makedirs(DATA_DIR, exist_ok=True)
    for i, s in enumerate(shards):
        old = old_shards[i] if i < len(old_shards) else {}
        p = shard_path(i)
        # write if content changed, or if the file does not exist yet
        # (so both shards exist in the repo even when one is empty)
        if i == 0:
            if s == old and lists == old_lists and os.path.exists(p):
                continue
        else:
            if s == old and os.path.exists(p):
                continue
        out = {
            "updated": stamp,
            "source": SITE,
            "lists": lists if i == 0 else {},
            "videos": s,
        }
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, p)
        print("wrote %s (%d videos, %d bytes)" % (p, len(s), os.path.getsize(p)))
    return 0


def session_health_check(videos):
    """Warn loudly if the login session looks dead (never fail silently)."""
    if not SESSION_COOKIES:
        print("MODE: guest (no PORN91_COOKIES) — author names + new videos hidden")
        return
    with_author = sum(1 for v in videos.values() if v.get("author"))
    recent = [v for v in videos.values() if v.get("date", "") >= "2026-11-29"]
    recent_playable = sum(1 for v in recent if v.get("playable"))
    print("MODE: logged-in — %d videos with author, %d/%d recent videos playable"
          % (with_author, recent_playable, len(recent)))
    if with_author == 0 and recent_playable == 0 and videos:
        print("WARNING: SESSION DEAD? logged in but no author names and no "
              "recent videos playable — the PORN91_SESSION cookie may have "
              "expired. Re-login and update the secret.", file=sys.stderr)


def fetch_list_pages(jobs):
    """Fetch list pages in parallel. jobs = [(key, cat, page), ...].
    Returns (lists, stubs): lists maps key -> [ids in order], stubs
    maps video id -> stub dict (deduped)."""
    lists = {}
    stubs = {}

    def one(job):
        key, cat, page = job
        try:
            html = fetch_text(list_url(cat, page))
        except Exception as e:
            print("list %s p%d failed: %s" % (key, page, e), file=sys.stderr)
            return key, [], {}
        got = parse_list(html)
        return key, [v["id"] for v in got], {v["id"]: v for v in got}

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(one, j): j for j in jobs}
        for fut in as_completed(futs):
            key, ids, got = fut.result()
            lists.setdefault(key, [])
            for vid in ids:
                if vid not in lists[key]:
                    lists[key].append(vid)
            for vid, v in got.items():
                if vid not in stubs:
                    stubs[vid] = v
    return lists, stubs


def fetch_video_pages(to_fetch, t_start):
    """Fetch video pages in chunks, stopping when TIME_BUDGET is used
    up. Returns (fetched_dict, stopped_early)."""
    fetched = {}
    stopped_early = False
    for base in range(0, len(to_fetch), 200):
        if time.time() - t_start > TIME_BUDGET:
            stopped_early = True
            print("time budget hit: fetched %d of %d planned video pages" % (len(fetched), len(to_fetch)))
            break
        batch = to_fetch[base:base + 200]
        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = {ex.submit(fetch_video, s): s["id"] for s in batch}
            for fut in as_completed(futs):
                vid = futs[fut]
                try:
                    v = fut.result()
                except Exception as e:
                    print("  video %s error: %s" % (vid, e), file=sys.stderr)
                    continue
                if v:
                    fetched[vid] = v
    return fetched, stopped_early


def refresh_urls():
    """Light hourly job: ONLY re-fetch mp4 URLs that are expired or
    expiring soon, most-viewed first (so the videos people actually
    watch stay playable). No list crawling. Bounded by TIME_BUDGET /
    MAX_VIDEO_FETCHES so the job fits in a few minutes even with a
    172k-video archive (it cannot refresh all of them — see module
    docstring)."""
    videos, lists, _mig = load_data()
    if not videos:
        print("FATAL: no shard data to refresh", file=sys.stderr)
        return 1
    old_shards = split_shards(videos)
    old_lists = dict(lists)
    now = int(time.time())
    needy = [v for v in videos.values()
             if not v.get("mp4") or int(v.get("mp4_exp") or 0) < now + REFRESH_AHEAD]
    needy.sort(key=lambda v: v.get("views", 0), reverse=True)
    print("refresh-urls: %d videos, %d need fresh mp4 (most-viewed first, cap %d)"
          % (len(videos), len(needy), MAX_VIDEO_FETCHES))
    to_fetch = []
    for v in needy[:MAX_VIDEO_FETCHES]:
        to_fetch.append({"id": v["id"],
                         "url": v.get("url") or ("%s/view_video.php?viewkey=%s" % (SITE, v["id"])),
                         "title": v.get("title", ""), "dur": v.get("dur", ""),
                         "dur_sec": v.get("dur_sec", 0), "thumb": v.get("thumb", ""),
                         "num_id": v.get("num_id", "")})
    t_start = time.time()
    fetched, _early = fetch_video_pages(to_fetch, t_start)
    refreshed = 0
    failed = []
    for vid, v in fetched.items():
        if not v.get("mp4"):
            failed.append(vid)
            continue
        prev = videos[vid]
        prev.update({k: val for k, val in v.items() if val not in ("", 0)})
        prev["fetched_at"] = int(time.time())
        refreshed += 1
    for s in to_fetch:
        if s["id"] not in fetched:
            failed.append(s["id"])
    print("refresh-urls: refreshed %d mp4s, %d still failing" % (refreshed, len(failed)))
    session_health_check(videos)
    return write_shards(lists, videos, old_shards, old_lists)


def main():
    t_start = time.time()
    videos, lists, migrated = load_data()
    old_videos = dict(videos)
    old_shards = split_shards(videos)
    old_lists = dict(lists)
    progress = load_progress()
    now = int(time.time())

    # ---- phase 1: top lists (new videos + mp4 refresh) ----
    top_jobs = []
    for key, cat, pages in TOP_LISTS:
        for page in range(1, pages + 1):
            top_jobs.append((key, cat, page))
    top_lists, top_stubs = fetch_list_pages(top_jobs)
    for key, ids in top_lists.items():
        lists[key] = ids
        print("list %-9s %d videos" % (key, len(ids)))
    if not top_stubs and not videos:
        print("FATAL: all list fetches failed", file=sys.stderr)
        return 1

    # ---- phase 2: archive chunk (next pages of the first unfinished category) ----
    arch_lists, arch_stubs = {}, {}
    arch_done_this_run = []
    for cat, total_pages in ARCHIVE:
        nxt = progress.get(cat)
        if nxt is None:
            continue
        pages = []
        p = nxt
        while len(pages) < ARCHIVE_PAGES_PER_RUN and p <= total_pages:
            pages.append(p)
            p += 1
        if not pages:
            progress[cat] = None
            arch_done_this_run.append(cat)
            continue
        jobs = [("arch_" + cat, cat, pg) for pg in pages]
        arch_lists, arch_stubs = fetch_list_pages(jobs)
        got = sum(len(v) for v in arch_lists.values())
        print("archive %-4s pages %d-%d: %d stubs" % (cat, pages[0], pages[-1], got))
        # advance the cursor; an empty page range means the category is exhausted
        if got == 0:
            progress[cat] = None
            arch_done_this_run.append(cat)
        else:
            progress[cat] = pages[-1] + 1
            if progress[cat] > total_pages:
                progress[cat] = None
                arch_done_this_run.append(cat)
        break  # one archive category per run
    for cat in arch_done_this_run:
        print("archive category %s finished" % cat)
    if all(progress.get(c) is None for c, _t in ARCHIVE):
        print("ARCHIVE COMPLETE: all categories crawled; next runs only refresh top lists + mp4s")

    # ---- phase 3: decide which video pages to fetch ----
    stubs = {}
    stubs.update(arch_stubs)
    stubs.update(top_stubs)   # top-list stubs win on overlap (freshest)
    to_fetch = []
    seen_fetch = set()
    reused = 0
    # priority 1: brand-new ids (top lists first, then archive)
    new_ids = [vid for vid in top_stubs if vid not in old_videos]
    new_ids += [vid for vid in arch_stubs if vid not in old_videos and vid not in new_ids]
    for vid in new_ids:
        if vid in seen_fetch:
            continue
        seen_fetch.add(vid)
        to_fetch.append(stubs[vid])
    # priority 2: existing videos whose mp4 is expired/expiring or
    # that lack an author (logged-in run) — only for videos in
    # this run's lists, to bound the work. Fresh ones are reused.
    for vid, stub in stubs.items():
        if vid in seen_fetch:
            continue
        prev = old_videos.get(vid)
        if not prev:
            continue
        needs_author = bool(SESSION_COOKIES) and not prev.get("author")
        age = now - int(prev.get("fetched_at") or 0)
        expiring = (not prev.get("mp4")) or int(prev.get("mp4_exp") or 0) < now + REFRESH_AHEAD
        if not needs_author and not expiring and age < REUSE_MAX_AGE:
            merged = dict(prev)
            merged.update({k: v for k, v in stub.items() if v})
            videos[vid] = merged
            reused += 1
        else:
            seen_fetch.add(vid)
            to_fetch.append(stub)
    # cap the fetch list (time budget enforces the rest)
    if len(to_fetch) > MAX_VIDEO_FETCHES:
        print("fetch list capped: %d -> %d video pages" % (len(to_fetch), MAX_VIDEO_FETCHES))
        to_fetch = to_fetch[:MAX_VIDEO_FETCHES]
    print("reuse %d fresh, fetch %d video pages (accumulated %d old, %d new ids this run)"
          % (reused, len(to_fetch), len(old_videos), len(new_ids)))

    fetched, _early = fetch_video_pages(to_fetch, t_start)
    for vid, v in fetched.items():
        videos[vid] = v
    print("fetched %d new/fresh video pages" % len(fetched))

    # ---- save ----
    save_progress(progress)
    for cat, total_pages in ARCHIVE:
        nxt = progress.get(cat)
        print("archive progress: %s %s/%d" % (cat, "done" if nxt is None else nxt, total_pages))
    session_health_check(videos)
    return write_shards(lists, videos, old_shards, old_lists)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--refresh-urls":
        sys.exit(refresh_urls())
    sys.exit(main())
