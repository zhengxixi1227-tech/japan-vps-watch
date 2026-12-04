#!/usr/bin/env python3
"""hstv official mirror fetcher — 91porn.com -> hstv/data/videos.json.

Runs in GitHub Actions every 30 min (see .github/workflows/hstv-refresh.yml)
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

Archive scale (measured 2026-12-05 from "Videos 1-24 of N" on list
pages): hot 60-71, top 919, mf (most favorited = whole archive sorted
by favorites) 151,553, md 4,313, ori 15,869. The true archive is
~150k videos — a single static JSON cannot hold all of it for a phone,
so the mirror indexes the most-favorited + most-discussed + recent
videos and ACCUMULATES across runs (old videos are kept, new ones are
added) up to MAX_VIDEOS.

Two rhythms (2026-12-05): the full crawl runs every 6h
(hstv-refresh.yml) — new videos + archive growth. A light hourly job
(hstv-url-refresh.yml) runs `python3 hstv/fetch.py --refresh-urls`
and ONLY re-fetches mp4 URLs that are expired/expiring for videos
already in videos.json, without re-crawling lists (mp4s expire ~2h
after fetch). Both jobs share one concurrency group so they never
clobber videos.json.

Writes hstv/data/videos.json atomically. On total failure it exits 1
WITHOUT touching the old file. A near-empty result (<50 videos) is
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
DATA_PATH = os.path.join(BASE, "data", "videos.json")

# (list key, category or 'index', pages)
# mf (most favorited) IS the archive sorted by favorites, so it gets
# the deepest crawl; hot only has ~70 videos total.
LISTS = [
    ("today", "index", 1),
    ("hot", "hot", 10),
    ("month", "top", 10),
    ("faved", "mf", 40),
    ("discussed", "md", 10),
    ("ori", "ori", 10),
    ("lastmonth", "top&m=-1", 5),
]
PAGE_SIZE = 24
REUSE_MAX_AGE = 90 * 60          # reuse an mp4 younger than 90 min
MAX_VIDEOS = 5000                # accumulate across runs, cap by size
MIN_VIDEOS_OK = 50
WORKERS = 8
REFRESH_AHEAD = 30 * 60          # --refresh-urls: re-fetch mp4s expiring within 30 min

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
        if not title or not is_domestic(title):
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


def load_old():
    try:
        with open(DATA_PATH, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d.get("videos"), dict) and d["videos"]:
            return d
    except Exception:
        pass
    return {"videos": {}, "lists": {}}


def write_out(lists, videos):
    dated = [v for v in videos.values() if v.get("date")]
    dated.sort(key=lambda v: v["date"], reverse=True)
    lists["new"] = [v["id"] for v in dated[:72]]
    total = len(videos)
    playable = sum(1 for v in videos.values() if v.get("playable"))
    with_author = sum(1 for v in videos.values() if v.get("author"))
    print("total videos: %d (playable %d, with author %d)" % (total, playable, with_author))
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


def refresh_urls():
    """Light hourly job: ONLY re-fetch mp4 URLs that are expired or
    expiring soon for videos already in videos.json. No list crawling,
    except a bounded fallback: if a stored c= link fails, re-fetch the
    exact list page that video sits on (from the stored lists arrays)
    to harvest a fresh c= link and retry once."""
    old = load_old()
    videos = old.get("videos") or {}
    lists = old.get("lists") or {}
    if not videos:
        print("FATAL: no videos.json to refresh", file=sys.stderr)
        return 1
    now = int(time.time())
    to_fetch = []
    for vid, v in videos.items():
        exp = int(v.get("mp4_exp") or 0)
        if not v.get("mp4") or exp < now + REFRESH_AHEAD:
            to_fetch.append({"id": vid, "url": v.get("url") or ("%s/view_video.php?viewkey=%s" % (SITE, vid)),
                             "title": v.get("title", ""), "dur": v.get("dur", ""),
                             "dur_sec": v.get("dur_sec", 0), "thumb": v.get("thumb", ""),
                             "num_id": v.get("num_id", "")})
    print("refresh-urls: %d videos, %d need fresh mp4" % (len(videos), len(to_fetch)))
    refreshed = 0
    failed = []
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(fetch_video, s): s["id"] for s in to_fetch}
        for fut in as_completed(futs):
            vid = futs[fut]
            try:
                v = fut.result()
            except Exception as e:
                print("  video %s error: %s" % (vid, e), file=sys.stderr)
                failed.append(vid)
                continue
            if not v or not v.get("mp4"):
                failed.append(vid)
                continue
            prev = videos[vid]
            prev.update({k: val for k, val in v.items() if val not in ("", 0)})
            prev["fetched_at"] = int(time.time())
            refreshed += 1
    if failed:
        print("refresh-urls: %d stored links failed, retrying via fresh list pages" % len(failed))
        # Map video -> (list key, page) from the stored lists arrays.
        where = {}
        for key, ids in lists.items():
            if key in ("new",):
                continue
            for i, vid in enumerate(ids):
                if vid in failed and vid not in where:
                    where[vid] = (key, i // PAGE_SIZE + 1)
        # Category per list key (must match LISTS).
        cat_of = {"today": "index", "hot": "hot", "month": "top", "faved": "mf",
                  "discussed": "md", "ori": "ori", "lastmonth": "top&m=-1"}
        retry_stubs = {}
        for vid, (key, page) in where.items():
            try:
                html = fetch_text(list_url(cat_of[key], page))
            except Exception as e:
                print("  list %s p%d re-fetch failed: %s" % (key, page, e), file=sys.stderr)
                continue
            for v in parse_list(html):
                if v["id"] in failed:
                    retry_stubs[v["id"]] = v
        print("refresh-urls: harvested %d fresh links for failed videos" % len(retry_stubs))
        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = {ex.submit(fetch_video, s): s["id"] for s in retry_stubs.values()}
            for fut in as_completed(futs):
                vid = futs[fut]
                try:
                    v = fut.result()
                except Exception:
                    continue
                if not v or not v.get("mp4"):
                    continue
                prev = videos[vid]
                prev.update({k: val for k, val in v.items() if val not in ("", 0)})
                prev["fetched_at"] = int(time.time())
                refreshed += 1
                failed.remove(vid)
    print("refresh-urls: refreshed %d mp4s, %d still failing" % (refreshed, len(failed)))
    session_health_check(videos)
    return write_out(lists, videos)


def main():
    old = load_old()
    old_videos = old.get("videos") or {}
    now = int(time.time())
    lists = {}
    stubs = {}
    for key, cat, pages in LISTS:
        ids = []
        for page in range(1, pages + 1):
            try:
                html = fetch_text(list_url(cat, page))
            except Exception as e:
                print("list %s p%d failed: %s" % (key, page, e), file=sys.stderr)
                continue
            for v in parse_list(html):
                if v["id"] not in ids:
                    ids.append(v["id"])
                if v["id"] not in stubs:
                    stubs[v["id"]] = v
        lists[key] = ids
        print("list %-9s %d videos" % (key, len(ids)))
    if not stubs:
        print("FATAL: all list fetches failed", file=sys.stderr)
        return 1
    to_fetch = []
    reused = 0
    # ACCUMULATE: start from everything already indexed, then update
    # with this run's videos. Old videos not in today's lists stay.
    videos = dict(old_videos)
    for vid, stub in stubs.items():
        prev = old_videos.get(vid)
        # Re-fetch once if the old entry has no author (guest-era entry)
        # so the logged-in run picks up author names for all videos.
        needs_author = bool(SESSION_COOKIES) and prev and not prev.get("author")
        if (prev and prev.get("mp4") and not needs_author
                and (now - int(prev.get("fetched_at") or 0)) < REUSE_MAX_AGE):
            merged = dict(prev)
            merged.update({k: v for k, v in stub.items() if v})
            videos[vid] = merged
            reused += 1
        else:
            to_fetch.append(stub)
    print("reuse %d fresh, fetch %d video pages (accumulated %d old)"
          % (reused, len(to_fetch), len(old_videos)))
    fetched = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(fetch_video, s): s["id"] for s in to_fetch}
        for fut in as_completed(futs):
            vid = futs[fut]
            try:
                v = fut.result()
            except Exception as e:
                print("  video %s error: %s" % (vid, e), file=sys.stderr)
                continue
            if not v:
                continue
            videos[vid] = v
            fetched += 1
    print("fetched %d new/fresh video pages" % fetched)
    # Cap: always keep videos in the current lists; fill the rest of
    # the cap with the highest-viewed accumulated videos.
    if len(videos) > MAX_VIDEOS:
        in_lists = set()
        for ids in lists.values():
            in_lists.update(ids)
        keep = set(in_lists)
        rest = sorted((v for vid, v in videos.items() if vid not in keep),
                      key=lambda v: v.get("views", 0), reverse=True)
        for v in rest[:max(0, MAX_VIDEOS - len(keep))]:
            keep.add(v["id"])
        dropped = len(videos) - len(keep)
        videos = {vid: v for vid, v in videos.items() if vid in keep}
        for key in lists:
            lists[key] = [vid for vid in lists[key] if vid in videos]
        print("cap: dropped %d lowest-viewed accumulated videos" % dropped)
    session_health_check(videos)
    return write_out(lists, videos)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--refresh-urls":
        sys.exit(refresh_urls())
    sys.exit(main())
