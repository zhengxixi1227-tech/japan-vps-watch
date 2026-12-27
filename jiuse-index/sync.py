#!/usr/bin/env python3
"""Jiuse search index slow sync (runs in GitHub Actions, never in Muse VM).

Goal: build a static keyword index from jiuse.ai list pages so deep
search pages (>417, past the source 10000 cap) can be served from our
own index while playback still uses the original jiuse chain and the
site keeps working without VPN. No 91porn.plus.

Slow by design: >=2.5s between requests, per-run page budget, backoff
and stop-the-run on rate-limit signals. Incremental + resumable:
state.json holds cursors; index.json accumulates deduped cards.
Re-running is safe; bump run-id.txt to start a fresh keyword round
(state keeps items, cursors reset only if keyword changes).

Phases for one keyword:
  1. slices: search sort=new pages, sort=hot pages, views>=1000 pages
  2. authors: authors seen in slices, fetch each author's full list,
     keep items whose title contains the keyword (low-view old items)
Output: index.json (date-desc), summary.json, state.json next to script.
Stdlib only.
"""
import html as htmlmod
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SRC = "https://jiuse.ai"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")
KEYWORDS = [("熟女", "shunu"), ("肥熟", "feishu"),
            ("坦克", "tanke"), ("熟妇", "shufu"),
            ("拳交", "quanjiao")]  # added 2026-12-28, Wang approved
KEYWORD = KEYWORDS[0][0]
KW_ROOT = ROOT
DELAY = float(os.environ.get("JIUSE_DELAY", "2.5"))          # sec/request
PAGE_BUDGET = int(os.environ.get("JIUSE_PAGE_BUDGET", "100"))  # pages/run
TIME_BUDGET = int(os.environ.get("JIUSE_TIME_BUDGET", "300"))  # sec/run
SLICE_MAX = {"new": 417, "hot": 417, "views": 420}
AUTHOR_MAX_PAGES = 420

CARD_RE = re.compile(
    r'href="/video/(view|viewhd)/([a-z0-9]+)"[\s\S]{0,600}?'
    r'<img[^>]+alt="([^"]*)"[^>]+src="([^"]+)"[\s\S]{0,300}?'
    r'<span[^>]*duration[^>]*>([^<]+)</span>[\s\S]{0,800}?'
    r'作者:\s*<a[^>]+href="/author/([^"]+)"[^>]*>([^<]+)</a>[\s\S]{0,300}?'
    r'<time[^>]*>([^<]+)</time>(?:&nbsp;\|&nbsp;([^<]+))?')


def parse_cards(page_html):
    out, seen = [], set()
    for m in CARD_RE.finditer(page_html):
        vid = m[2]
        if vid in seen or m[7] == "JIUSE":
            continue
        seen.add(vid)
        out.append({
            "id": vid, "hd": m[1] == "viewhd",
            "title": htmlmod.unescape(m[3]), "img": m[4],
            "dur": m[5].strip(),
            "author": urllib.parse.unquote(m[6]).replace("+", " "),
            "authorName": htmlmod.unescape(m[7]),
            "date": m[8].strip(), "views": (m[9] or "").strip(),
        })
    return out


def total_videos(page_html):
    m = re.search(r"共计\s*(\d+)(\+)?\s*个视频", page_html)
    return (int(m[1]), bool(m[2])) if m else (0, False)


class RateLimited(Exception):
    pass


class NotFound(Exception):
    pass


_last_fetch = [0.0]


def fetch(path):
    wait = DELAY - (time.time() - _last_fetch[0])
    if wait > 0:
        time.sleep(wait)
    _last_fetch[0] = time.time()
    req = urllib.request.Request(
        SRC + path, headers={"User-Agent": UA, "Referer": SRC + "/"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            body = r.read().decode("utf-8", "replace")
            status = r.status
    except urllib.error.HTTPError as e:
        if e.code in (403, 429, 503):
            raise RateLimited(f"HTTP {e.code} {path}")
        if e.code == 404:
            raise NotFound(path)
        raise
    if status != 200 or len(body) < 2000 or re.search(
            r"Attention Required|Just a moment|cf-challenge", body, re.I):
        raise RateLimited(f"challenge/short page {path} len={len(body)}")
    return body


def load_json(name, default):
    p = KW_ROOT / name
    if p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            pass
    return default


def save_json(name, data):
    p = KW_ROOT / name
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False,
                              separators=(",", ":")), encoding="utf-8")
    tmp.replace(p)


def run_one():
    t0 = time.time()
    run_id = ""
    if (ROOT / "run-id.txt").exists():
        run_id = (ROOT / "run-id.txt").read_text(encoding="utf-8").strip()
    state = load_json("state.json", {})
    if state.get("keyword") != KEYWORD:
        state = {"keyword": KEYWORD, "phase": "slices",
                 "slice_next": {"new": 1, "hot": 1, "views": 1},
                 "slice_done": {}, "authors_queue": [],
                 "authors_done": [], "author_current": None,
                 "author_page": 1, "pages_fetched": 0, "runs": 0}
    index = load_json("index.json", {})
    items = index.get("items", {}) if isinstance(index, dict) else {}
    if state.get("complete") and state.get("run_id") == run_id:
        print("jiuse-index: complete for run-id", run_id, "items", len(items))
        return 0
    state["run_id"] = run_id
    state["runs"] = state.get("runs", 0) + 1
    fetched = added = 0
    note = ""

    def budget_left():
        return fetched < PAGE_BUDGET and time.time() - t0 < TIME_BUDGET

    def absorb(cards, keep_all=True):
        nonlocal added
        for c in cards:
            if not keep_all and KEYWORD not in c["title"]:
                continue
            if c["id"] not in items:
                added += 1
            items[c["id"]] = c

    try:
        # Phase 1: search slices
        if state["phase"] == "slices":
            for kind in ("new", "hot", "views"):
                while budget_left() and not state["slice_done"].get(kind):
                    pg = state["slice_next"][kind]
                    if pg > SLICE_MAX[kind]:
                        state["slice_done"][kind] = True
                        break
                    q = urllib.parse.quote(KEYWORD)
                    if kind == "views":
                        path = f"/search?keywords={q}&sort=new&views=1000&page={pg}"
                    else:
                        path = f"/search?keywords={q}&sort={kind}&page={pg}"
                    try:
                        body = fetch(path)
                    except NotFound:
                        print(f"slice {kind} p{pg}: 404, slice done", flush=True)
                        state["slice_done"][kind] = True
                        break
                    fetched += 1
                    cards = parse_cards(body)
                    absorb(cards)
                    tv, capped = total_videos(body)
                    print(f"slice {kind} p{pg}: {len(cards)} cards "
                          f"total={tv}{'+' if capped else ''} items={len(items)}",
                          flush=True)
                    state["slice_next"][kind] = pg + 1
                    if not cards or (tv and not capped and pg >= -(-tv // 24)):
                        state["slice_done"][kind] = True
            if all(state["slice_done"].get(k) for k in SLICE_MAX):
                authors = {}
                for c in items.values():
                    if c.get("author"):
                        authors[c["author"]] = authors.get(c["author"], 0) + 1
                state["authors_queue"] = [a for a, _ in sorted(
                    authors.items(), key=lambda x: -x[1])]
                state["phase"] = "authors"
                print(f"slices done, authors queued {len(state['authors_queue'])}",
                      flush=True)
        # Phase 2: author expansion
        if state["phase"] == "authors":
            done_set = set(state.get("authors_done", []))
            while budget_left():
                if not state.get("author_current"):
                    queue = [a for a in state["authors_queue"]
                             if a not in done_set]
                    if not queue:
                        state["phase"] = "complete"
                        state["complete"] = True
                        break
                    state["author_current"] = queue[0]
                    state["author_page"] = 1
                author = state["author_current"]
                pg = state["author_page"]
                path = "/author/" + urllib.parse.quote(author)
                if pg > 1:
                    path += f"/{pg}"
                try:
                    body = fetch(path)
                except NotFound:
                    print(f"author {author} p{pg}: 404, author done", flush=True)
                    done_set.add(author)
                    state["authors_done"] = sorted(done_set)
                    state["author_current"] = None
                    continue
                fetched += 1
                cards = parse_cards(body)
                before = len(items)
                absorb(cards, keep_all=False)
                print(f"author {author} p{pg}: {len(cards)} cards "
                      f"+{len(items)-before} kept items={len(items)}",
                      flush=True)
                if not cards or pg >= AUTHOR_MAX_PAGES:
                    done_set.add(author)
                    state["authors_done"] = sorted(done_set)
                    state["author_current"] = None
                else:
                    state["author_page"] = pg + 1
    except RateLimited as e:
        note = f"rate-limited, pausing until next run: {e}"
        print("jiuse-index:", note, flush=True)
        time.sleep(30)  # cool down; next scheduled run resumes
    except Exception as e:  # keep progress, resume next run
        note = f"error, resume next run: {type(e).__name__}: {e}"
        print("jiuse-index:", note, flush=True)

    state["pages_fetched"] = state.get("pages_fetched", 0) + fetched
    state["updated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    state["note"] = note
    ordered = sorted(items.values(),
                     key=lambda c: (c.get("date", ""), c["id"]), reverse=True)
    save_json("index.json", {
        "keyword": KEYWORD, "count": len(ordered),
        "generated_at": state["updated_at"],
        "items": {c["id"]: c for c in ordered},
        "order": [c["id"] for c in ordered],
    })
    dates = [c["date"] for c in ordered if c.get("date")]
    summary = {
        "keyword": KEYWORD, "count": len(ordered),
        "oldest": min(dates) if dates else None,
        "newest": max(dates) if dates else None,
        "phase": state["phase"], "complete": bool(state.get("complete")),
        "slice_next": state.get("slice_next"),
        "authors_total": len(state.get("authors_queue", [])),
        "authors_done": len(state.get("authors_done", [])),
        "pages_fetched_total": state["pages_fetched"],
        "runs": state["runs"], "updated_at": state["updated_at"],
        "note": note,
    }
    save_json("summary.json", summary)
    save_json("state.json", state)
    print("jiuse-index summary:", json.dumps(summary, ensure_ascii=False),
          f"this run fetched={fetched} added={added} "
          f"{time.time()-t0:.0f}s", flush=True)
    return 0


def main():
    """Round-robin one keyword per run; total budget unchanged.

    Order per cycle: 熟女 -> 肥熟 -> 坦克 -> 熟妇 -> 拳交,
    each run <=100 pages at >=2.5s/request, so source load is identical
    to the single-keyword setup. Completed keywords are skipped.
    Legacy root state/index/summary migrate into shunu/ on first run.
    """
    global KEYWORD, KW_ROOT
    import shutil
    legacy = ROOT / "state.json"
    shunu = ROOT / KEYWORDS[0][1]
    if legacy.exists() and not (shunu / "state.json").exists():
        shunu.mkdir(exist_ok=True)
        for name in ("state.json", "index.json", "summary.json"):
            src = ROOT / name
            if src.exists():
                shutil.move(str(src), str(shunu / name))
        print("jiuse-index: migrated legacy files to shunu/", flush=True)
    rot_path = ROOT / "rotation.json"
    rot = {}
    if rot_path.exists():
        try:
            rot = json.loads(rot_path.read_text(encoding="utf-8"))
        except Exception:
            rot = {}
    start = int(rot.get("next", 0)) % len(KEYWORDS)
    for i in range(len(KEYWORDS)):
        kw, slug = KEYWORDS[(start + i) % len(KEYWORDS)]
        KW_ROOT = ROOT / slug
        KW_ROOT.mkdir(exist_ok=True)
        st = {}
        sp = KW_ROOT / "state.json"
        if sp.exists():
            try:
                st = json.loads(sp.read_text(encoding="utf-8"))
            except Exception:
                st = {}
        if st.get("complete"):
            continue
        KEYWORD = kw
        rot["next"] = (start + i + 1) % len(KEYWORDS)
        rot["last"] = kw
        rot_path.write_text(json.dumps(rot, ensure_ascii=False),
                            encoding="utf-8")
        print(f"jiuse-index: this run keyword={kw} dir={slug}", flush=True)
        return run_one()
    print("jiuse-index: all keywords complete", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
