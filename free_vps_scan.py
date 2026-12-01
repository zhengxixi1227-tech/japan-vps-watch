#!/usr/bin/env python3
"""Free VPS / node-host lead watcher. Stdlib only.

Scans public sources every 2 hours for NEW free VPS/hosting that can run
an Xray/VLESS node, pre-checks each candidate's details on its official
homepage, and only then records it as a lead. Runs in GitHub Actions
(repo zhengxixi1227-tech/japan-vps-watch, workflow free-vps-scan.yml);
it never burns Muse quota. A hook watches FREE_VPS_LEADS.md and wakes
Muse only when that file changes, i.e. only when a NEW pre-checked lead
appears.

Source priority (Wang 2026-12-01 16:38):
  1. X/Twitter posts FIRST -- the main source. (DDG HTML search +
     FxTwitter mirror; no X API key, no login.)
  2. GitHub repo search as the fallback when X gives nothing: look for
     free-VPS deployment projects / lists (e.g. a new alwaysdata-xray
     style repo). Uses the public Search API; GITHUB_TOKEN from the
     Actions environment when present.
  3. LowEndTalk RSS, NodeSeek, LINUX DO latest topics as extra nets.
  NO Telegram (Wang: hard to scan, needs joining groups, timeliness
  uncertain -- dropped 2026-12-01).
Watched homepages: vpsfree.io slot counter, skeet.cc.cd up/down.

Wang's rules (2026-12-01, standing):
  - Free VPS/hosting to build nodes. Judge mainly by the comments
    section: comments saying it clearly cannot build nodes = truly
    cannot; official "strictly forbidden, ban if found" wording = it
    CAN technically be built (boilerplate, not a technical block).
  - Free only: no bank card, no phone verification, no real-name /
    passport / KYC. Must be activatable from mainland China.
  - Must be able to run a node: root/SSH, or a panel/terminal that
    runs a long-lived process. PaaS-only, no-SSH, auto-sleeping or
    8-hour-max sandboxes do not count.
  - Asia (HK/SG/JP/KR/TW) preferred, but a good non-Asia host is still
    a lead (ranked lower). A ban on a free host is no loss ("封了就
    封了，反正也是免费的").
  - 2026-12-01 lesson (Altare): check ALL preconditions BEFORE
    registering, including steps that only come after registration
    succeeds (Altare signup is email-only, but starting a server
    needs a linked Discord account -- discovered too late, two
    registrations wasted). That is what the pre-check below is for.

Pre-check (runs for every paper-match candidate, on the candidate's
official homepage):
  1. Homepage must load (HTTP 200).
  2. A free tier/plan must actually be mentioned on the homepage.
  3. No hard blocker on the homepage: card required, phone
     verification, ID/passport/KYC, Discord login/link required,
     student verification.
  4. Region, specs (RAM/CPU) and renewal terms are extracted when
     the homepage states them.
Only candidates passing all of 1-3 are written to FREE_VPS_LEADS.md.
Anything else is recorded in state["pending"] with its reason and is
NOT reported -- an unverifiable lead is not a lead.

Exit code is always 0 so the scheduled workflow never fails on a
single unreachable target. FREE_VPS_LEADS.md is only rewritten when a
NEW pre-checked lead appears, so the file changing IS the wake signal.
"""

import html as htmlmod
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")

BASE = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(BASE, "free_vps_state.json")
LEADS_FILE = os.path.join(BASE, "FREE_VPS_LEADS.md")

# ---------------------------------------------------------------- sources
LET_RSS = "https://lowendtalk.com/discussions/feed.rss"
NODESEEK_LATEST = "https://www.nodeseek.com/latest.json"
LINUXDO_LATEST = "https://linux.do/latest.json"

# No Telegram sources (Wang 2026-12-01: hard to scan, needs joining
# groups, timeliness uncertain -- dropped).

# Provider homepages watched for stock changes. Only two have a stock
# signal visible on the PUBLIC page (no login needed):
#   - vpsfree.io: a free-tier slot counter ("54 slots available").
#   - skeet.cc.cd: up/down (it was returning Cloudflare 1033).
# Other providers (vyce, natbox, hax, altare) show stock only AFTER
# login, so their homepages cannot be watched -- a "no sold-out marker
# on the homepage" reading is NOT availability (vyce's homepage is
# pure marketing while its free pool is full). Do not re-add them here.
WATCHED_PAGES = [
    ("vpsfree", "https://vpsfree.io"),
    ("skeet", "http://skeet.cc.cd"),
]
VPSFREE_SLOTS_RE = re.compile(
    r"IN STOCK.{0,500}?(\d+)\s+slots available", re.S | re.I)
VPSFREE_SLOTS_FALLBACK_RE = re.compile(r"(\d+)\s+slots available", re.I)

# ---------------------------------------------------------------- filters
# Anchor: the post must be ABOUT a free VPS/server offer.
ANCHOR_KW = ["免费 VPS", "免费VPS", "free VPS", "free vps", "Free VPS",
             "免费服务器", "免费云服务器", "free server", "免费 NAT",
             "free NAT", "白嫖 VPS", "公益 VPS", "免费主机",
             "free VPS trial", "免费试用 VPS"]
# Context: must mention a server/VPS/hosting.
CONTEXT_KW = ["VPS", "vps", "服务器", "云服务器", "主机", "NAT"]
# Hard blockers stated IN THE POST (registration requirement).
POST_BLOCKER_KW = ["credit card required", "requires a credit card",
                   "card required", "需要绑卡", "必须绑卡", "需绑卡",
                   "phone verification", "phone number required",
                   "需要手机号验证", "需实名", "实名认证", "实名制",
                   "passport", "护照", "KYC", "身份证",
                   "student verification", "学生认证", "教育邮箱",
                   "需要邀请码", "invite code required"]
# "Cannot run a node" markers in the post/comments.
CANNOT_NODE_KW = ["不能搭节点", "不能建节点", "不能跑节点",
                  "cannot run a proxy", "cannot build a node",
                  "no public port", "无公网", "没有公网",
                  "no SSH", "无 SSH", "不支持 SSH",
                  "sleeps after", "auto-pause", "自动暂停",
                  "8h", "8小时", "max 8 hours"]
# Providers already known/checked -- never re-report as new. (Names and
# domains; matched case-insensitively against post text + URLs.)
KNOWN = [
    "alwaysdata", "altare", "hax.co.id", "hax", "ulzix", "tamago",
    "serv00", "vpsfree.io", "vyce", "nodaroo", "natbox", "ly-y.cn",
    "leaf", "oracle", "gcp", "google cloud", "aws", "amazon",
    "azure", "alibaba", "tencent", "euserv", "koyeb", "woiden",
    "neoheberg", "vpswala", "dartnode", "alavps", "karvl", "luckvm",
    "lightnode", "pxxl", "cloady", "codesandbox", "dgncloud",
    "恒创", "evolution host", "ibm linuxone", "vpsfree.org",
    "pulseheberg", "firstheberg", "freevps.us", "vultr",
    "liveterminal", "1free.eu", "simular", "hoody", "plutobyte",
    "pulsarcloud", "qwenpaw", "instabox", "openworld",
    "theultrahost", "atlantic.net", "racknerd", "kamatera",
    "khanwebhost", "uppcoder", "liberclaw", "skeet",
]

# ---------------------------------------------------------------- pre-check
# Free-tier signals on a homepage.
FREE_RE = re.compile(
    r"free\s+(vps|server|tier|plan|trial|instance|cloud)|"
    r"免费\s*(vps|服务器|套餐|计划|试用|云服务器)|"
    r"\$0(\.00)?\s*(/|\b)|no credit card|no card required|"
    r"无需绑卡|不用绑卡|不要信用卡", re.I)
# Hard blockers on a homepage (name, patterns). A match fails pre-check.
HOMEPAGE_BLOCKERS = [
    ("card required", ["credit card required", "card required",
                       "requires a credit card", "a valid credit card",
                       "需要信用卡", "需绑定信用卡", "必须绑定信用卡"]),
    ("phone verification", ["phone verification", "phone number required",
                            "verify your phone", "需要手机号验证",
                            "需绑定手机", "手机号验证"]),
    ("ID / passport / KYC", ["passport", "government id",
                             "id verification", "identity verification",
                             "kyc", "实名", "身份证", "护照", "人脸识别",
                             "人脸验证"]),
    ("Discord required", ["discord"]),
    ("student verification", ["student verification", "student id",
                             "student email", "学生认证", "教育邮箱",
                             ".edu email"]),
]
# Soft notes on a homepage (reported with the lead, do not fail it).
HOMEPAGE_NOTES = [
    ("invite code", ["invite code", "邀请码"]),
    ("GitHub account age", ["github", "30 days"]),
    ("ad-supported renewal", ["watch an ad", "watch ads", "sponsor"]),
]
ASIA_RE = re.compile(
    r"hong kong|singapore|japan|tokyo|osaka|korea|seoul|taiwan|"
    r"香港|新加坡|日本|东京|大阪|韩国|首尔|台湾|亚洲|asia", re.I)
RAM_RE = re.compile(r"(\d+(?:\.\d+)?)\s*(MB|GB)\s*(RAM|内存|memory)?", re.I)
CPU_RE = re.compile(r"(\d+)\s*v?CPU|(\d+)\s*核", re.I)
RENEW_RE = re.compile(
    r"(\d+)\s*(days?|天)\s*(per run|valid|trial|renew|续|有效|试用)|"
    r"renew\w*\s*(every|each)?\s*(\d+)\s*(days?|天)|"
    r"(\d+)\s*(天|days?)\s*续", re.I)

# X discovery (same mechanism as keep-number-scan: DDG HTML search +
# FxTwitter mirror). X is the MAIN source (Wang 2026-12-01), so the
# query set is wider than the keep-number one. Only posts from the
# last 14 days count.
DDG_QUERIES = ["site:x.com 免费 VPS", "site:x.com free VPS",
               "site:x.com 免费VPS 亚洲", "site:x.com 白嫖 VPS",
               "site:x.com 免费服务器", "site:x.com free VPS trial"]
DDG_URL = "https://html.duckduckgo.com/html/?q=%s"
X_LINK_RE = re.compile(
    r"https?://x\.com/([A-Za-z0-9_]+)/(?:status|article)/(\d+)")
RECENCY_DAYS = 14

# GitHub repo search -- the fallback when X gives nothing (Wang
# 2026-12-01: "如果没办法可以去仓库里面寻找"). Public Search API:
# unauthenticated 10 search req/min; with GITHUB_TOKEN (provided by
# the Actions runner) 30/min. Only repos updated in the last 30 days.
GITHUB_QUERIES = ["free vps", "free-vps", "免费VPS", "free server"]
GITHUB_API = ("https://api.github.com/search/repositories"
              "?q=%s&sort=updated&order=desc&per_page=10")
GITHUB_RECENCY_DAYS = 30

FORUM_DOMAINS = ["linux.do", "nodeseek.com", "lowendtalk.com", "x.com",
                 "t.me", "github.com"]


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fetch(url, timeout=25, tries=2):
    """Return (ok, text_or_error). ok=False on DNS/HTTP/network failure."""
    last_err = "unknown error"
    for attempt in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return True, resp.read().decode("utf-8", errors="ignore")
        except Exception as e:  # noqa: BLE001 - record and retry
            last_err = str(e)[:120]
    return False, last_err


def clean_text(raw):
    text = re.sub(r"<[^>]+>", " ", raw)
    text = htmlmod.unescape(text)
    return re.sub(r"\s+", " ", text).strip()


def is_known(text, url=""):
    low = (text + " " + url).lower()
    return any(k in low for k in KNOWN)


def extract_homepage(text):
    """First URL in the text that is not a forum/social link."""
    for m in re.finditer(r"https?://[^\s\"'<>]+", text):
        url = m.group(0).rstrip(".,);]")
        host = urllib.parse.urlparse(url).netloc.lower()
        if not host:
            continue
        if any(d in host for d in FORUM_DOMAINS):
            continue
        if host.startswith("www."):
            host = host[4:]
        return url
    return ""


def precheck_homepage(url):
    """Check a candidate's official homepage.

    Returns (ok, details, fail_reason). details: region/specs/renewal/
    notes found on the page. ok=False means do NOT report the lead.
    """
    ok, body = fetch(url)
    if not ok:
        return False, {}, "homepage unreachable: %s" % body
    text = clean_text(body)[:30000]
    if not FREE_RE.search(text):
        return False, {}, "no free tier found on homepage"
    for name, pats in HOMEPAGE_BLOCKERS:
        for p in pats:
            if p.lower() in text.lower():
                # Discord only counts when it is a login/link requirement.
                if name == "Discord required":
                    low = text.lower()
                    if not any(k in low for k in
                               ["discord login", "login with discord",
                                "link discord", "connect discord",
                                "discord account", "discord required"]):
                        continue
                return False, {}, "blocked: %s" % name
    notes = []
    for name, pats in HOMEPAGE_NOTES:
        if any(p.lower() in text.lower() for p in pats):
            notes.append(name)
    region = "Asia" if ASIA_RE.search(text) else "non-Asia/unknown"
    ram = RAM_RE.search(text)
    cpu = CPU_RE.search(text)
    renew = RENEW_RE.search(text)
    details = {
        "region": region,
        "specs": "%s RAM %s" % (
            ("%s%s" % (ram.group(1), ram.group(2))) if ram else "?",
            ("CPU %s" % (cpu.group(1) or cpu.group(2))) if cpu else ""),
        "renewal": renew.group(0)[:60] if renew else "",
        "notes": notes,
    }
    return True, details, ""


def is_paper_candidate(text):
    """Paper match only -- before the homepage pre-check."""
    if len(text) < 20:
        return False, ""
    if is_known(text):
        return False, "known provider"
    anchor = [k for k in ANCHOR_KW if k in text or k.lower() in text.lower()]
    if not anchor:
        return False, "no free-VPS anchor"
    ctx = [k for k in CONTEXT_KW if k in text]
    if not ctx:
        return False, "no server context"
    for k in POST_BLOCKER_KW:
        if k in text or k.lower() in text.lower():
            return False, "post states a hard requirement: %s" % k
    for k in CANNOT_NODE_KW:
        if k in text or k.lower() in text.lower():
            return False, "post says it cannot run a node: %s" % k
    return True, "anchor=%s" % ",".join(anchor[:3])


# ---------------------------------------------------------------- scanners
def scan_let_rss():
    """Return (status, posts) from the LowEndTalk new-discussions RSS."""
    ok, body = fetch(LET_RSS)
    if not ok:
        return "unreachable", []
    posts = []
    for m in re.finditer(r"<item>(.*?)</item>", body, re.S):
        item = m.group(1)
        t = re.search(r"<title>(.*?)</title>", item, re.S)
        l = re.search(r"<link>(.*?)</link>", item, re.S)
        d = re.search(r"<pubDate>(.*?)</pubDate>", item, re.S)
        if not t or not l:
            continue
        title = clean_text(t.group(1))
        link = l.group(1).strip()
        date = ""
        if d:
            try:
                dt = datetime.strptime(d.group(1).strip(),
                                       "%a, %d %b %Y %H:%M:%S %z")
                date = dt.strftime("%Y-%m-%d")
            except Exception:  # noqa: BLE001
                pass
        if len(title) < 10:
            continue
        posts.append({"id": "let/%s" % re.sub(r"\W+", "_", link),
                      "date": date, "text": title, "url": link})
    if not posts:
        return "no_posts_parsed", []
    return "ok", posts


def scan_discourse_latest(url, prefix):
    """Return (status, posts) from a Discourse latest.json feed."""
    ok, body = fetch(url)
    if not ok:
        return "unreachable", []
    try:
        data = json.loads(body)
    except Exception:  # noqa: BLE001
        return "bad_json", []
    posts = []
    for t in data.get("topic_list", {}).get("topics", [])[:60]:
        title = t.get("title", "")
        if len(title) < 10:
            continue
        tid = t.get("id")
        posts.append({"id": "%s/%s" % (prefix, tid),
                      "date": (t.get("created_at") or "")[:10],
                      "text": title,
                      "url": "%s/t/topic/%s" % (
                          url.split("/latest.json")[0], tid)})
    if not posts:
        return "no_posts_parsed", []
    return "ok", posts


def fetch_github(url):
    """GET a GitHub API URL, with GITHUB_TOKEN when the runner has one."""
    headers = {"User-Agent": UA, "Accept": "application/vnd.github+json"}
    token = os.environ.get("GITHUB_TOKEN") or ""
    if token:
        headers["Authorization"] = "Bearer %s" % token
    for attempt in range(2):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=25) as resp:
                return True, resp.read().decode("utf-8", errors="ignore")
        except Exception as e:  # noqa: BLE001
            last_err = str(e)[:120]
    return False, last_err


def scan_github():
    """Return (status, posts) from GitHub repo search (fallback source).

    A repo is a candidate when its name/description mentions a free
    VPS/server offer and it was updated in the last 30 days. The repo's
    homepage (or the repo page itself) is what the pre-check fetches.
    """
    cutoff = datetime.now(timezone.utc).date().toordinal() \
        - GITHUB_RECENCY_DAYS
    posts = []
    queries_ok = 0
    for q in GITHUB_QUERIES:
        ok, body = fetch_github(GITHUB_API % urllib.parse.quote(q))
        if not ok:
            continue
        queries_ok += 1
        try:
            data = json.loads(body)
        except Exception:  # noqa: BLE001
            continue
        for r in data.get("items", [])[:10]:
            updated = (r.get("updated_at") or "")[:10]
            if updated:
                try:
                    y, mo, da = (int(x) for x in updated.split("-"))
                    if datetime(y, mo, da).date().toordinal() < cutoff:
                        continue
                except Exception:  # noqa: BLE001
                    pass
            name = r.get("full_name") or ""
            desc = r.get("description") or ""
            text = ("%s %s" % (name, desc)).strip()
            homepage = r.get("homepage") or ""
            posts.append({"id": "gh/%s" % re.sub(r"\W+", "_", name),
                          "date": updated, "text": text,
                          "url": r.get("html_url") or "",
                          "homepage": homepage})
    if queries_ok == 0:
        return "unreachable", []
    if not posts:
        return "no_posts_parsed", []
    return "ok", posts


def fetch_fxtweet(user, tid):
    """Return (text, date) for an X post via the FxTwitter mirror."""
    ok, body = fetch("https://api.fxtwitter.com/%s/status/%s"
                     % (user, tid))
    if not ok:
        return "", ""
    try:
        d = json.loads(body)
    except Exception:  # noqa: BLE001
        return "", ""
    tw = d.get("tweet") or {}
    raw = (tw.get("raw_text") or {}).get("text") or tw.get("text") or ""
    created = tw.get("created_at") or ""
    date = ""
    try:
        dt = datetime.strptime(created, "%a %b %d %H:%M:%S %z %Y")
        date = dt.strftime("%Y-%m-%d")
    except Exception:  # noqa: BLE001
        pass
    return raw, date


def scan_x():
    """Return (status, posts) from X via DDG search + FxTwitter reads."""
    found = {}
    queries_ok = 0
    for q in DDG_QUERIES:
        ok, body = fetch(DDG_URL % urllib.parse.quote(q))
        if not ok:
            continue
        queries_ok += 1
        for m in re.finditer(
                r'result__a[^>]*href="([^"]+)"[^>]*>(.*?)</a>',
                body, re.S):
            href = htmlmod.unescape(m.group(1))
            title = clean_text(m.group(2))
            mm = re.search(r"uddg=([^&]+)", href)
            if mm:
                href = urllib.parse.unquote(mm.group(1))
            xm = X_LINK_RE.search(href)
            if not xm or len(title) < 10:
                continue
            tid = xm.group(2)
            if tid not in found:
                found[tid] = {"user": xm.group(1), "title": title}
    if queries_ok == 0:
        return "unreachable", []
    if not found:
        return "no_posts_parsed", []
    cutoff = datetime.now(timezone.utc).date().toordinal() - RECENCY_DAYS
    posts = []
    for tid, info in list(found.items())[:60]:
        text, date = fetch_fxtweet(info["user"], tid)
        if not text.strip():
            text = info["title"]  # X Article: mirror has no body.
        if date:
            try:
                y, mo, da = (int(x) for x in date.split("-"))
                if datetime(y, mo, da).date().toordinal() < cutoff:
                    continue
            except Exception:  # noqa: BLE001
                pass
        posts.append({"id": "x/%s" % tid, "date": date, "text": text,
                      "url": "https://x.com/%s/status/%s"
                      % (info["user"], tid)})
    return "ok", posts


def check_watched_pages(prev_pages):
    """Check provider homepages for stock transitions.

    Returns (status_map, stock_leads). A stock lead is emitted only on
    a real transition: vpsfree's free-tier slot counter going from 0 /
    unknown to > 0, or skeet coming back up after being down. The first
    run seeds state and emits nothing.
    """
    status_map = {}
    stock_leads = []
    for name, url in WATCHED_PAGES:
        ok, body = fetch(url)
        prev = (prev_pages or {}).get(name, {})
        prev_state = prev.get("state", "unknown")
        if not ok:
            status_map[name] = {"state": "down",
                                "checked_utc": now_iso(),
                                "error": body[:80]}
            continue
        text = clean_text(body)[:20000]
        if name == "vpsfree":
            m = VPSFREE_SLOTS_RE.search(body) \
                or VPSFREE_SLOTS_FALLBACK_RE.search(body)
            slots = int(m.group(1)) if m else -1
            state = "available(%d)" % slots if slots > 0 else (
                "full" if slots == 0 else "unknown")
            status_map[name] = {"state": state, "checked_utc": now_iso(),
                                "url": url, "slots": slots}
            if slots > 0 and prev_state in ("full", "down", "unknown"):
                stock_leads.append({
                    "id": "stock/vpsfree",
                    "date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                    "text": "VPSFree.io free tier now shows %d slots "
                            "available (was: %s)." % (slots, prev_state),
                    "url": url,
                    "reason": "stock transition %s -> %d slots"
                              % (prev_state, slots),
                    "source": "watched-page",
                    "homepage": url,
                    "details": {"region": "non-Asia/unknown",
                                "specs": "1 vCPU / 192MB",
                                "renewal": "10 days per run",
                                "notes": []},
                })
        elif name == "skeet":
            up = bool(FREE_RE.search(text))
            state = "up" if up else "down"
            status_map[name] = {"state": state, "checked_utc": now_iso(),
                                "url": url}
            if up and prev_state == "down":
                stock_leads.append({
                    "id": "stock/skeet-back",
                    "date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                    "text": "skeet.cc.cd is reachable again (was returning "
                            "Cloudflare 1033 tunnel errors). Free VPN "
                            "registration may work again -- verify live.",
                    "url": url,
                    "reason": "site back up after outage",
                    "source": "watched-page",
                    "homepage": url,
                    "details": {"region": "unknown", "specs": "",
                                "renewal": "", "notes": []},
                })
    return status_map, stock_leads


# ---------------------------------------------------------------- state
def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, encoding="utf-8") as f:
                return json.load(f)
        except Exception:  # noqa: BLE001
            pass
    return {"seen_ids": [], "sources": {}, "leads": [], "pending": [],
            "pages": {}}


KNOWN_LEADS_BASELINE = """## 已知线索（已报过，不再重复提醒）

- **VPSFree.io** — https://vpsfree.io — 荷兰阿姆斯特丹，1 核 / 192MB，邮箱注册、无 KYC，10 天一续（看广告）。2026-12-01 正在注册。
- **vyce.cloud** — https://vyce.cloud — 2GB 内存、有亚洲区，GitHub 登录（账号需满 30 天）；长期满额无空位，等开放。
- **Nodaroo** — https://free.nodaroo.com — 评论证实能跑节点，但要 Discord 登录、无 root、只有 1 个端口、机器随机删。
- **natbox.io** — https://natbox.io/free-vps-trial — 1 个月试用，256MB、root，官方把个人 WireGuard VPN 列为试用用途；名额靠 Telegram 频道掉落，1–2 分钟抢光。
- **Leaf's VPS** — https://free.vps.ly-y.cn — 香港 4H4G，但 2 天就删机，邀请码 + 人工审核。
- **UlziX** — https://idc-new.ulzix.com — 账号已登入并验证；香港免费 NAT 当前无名额，等开放窗口。
- **Hax.co.id** — https://hax.co.id — 账号已注册激活；登录只能填 Telegram 绑定手机号，无二维码，暂登不进。
- **Altare** — https://console.altare.gg — 注册限流，明早再试；开机要绑 Discord，Wang 没有。
- **Tamago** — https://t.me/tamagonetwork — 群里不定期活动送免费机，目前无活动。
- **Alwaysdata** — 已搭过，手机测 YouTube 太慢，不能用。
- **skeet.cc.cd** — 免费 VPN 注册站，2026-12-01 仍挂着（Cloudflare 1033），等恢复。

"""


def render_leads(leads):
    lines = ["# Free VPS / node-host leads（免费搭节点线索）",
             "",
             "只记录**预检通过**的候选：官网能打开、确实有免费套餐、",
             "首页没发现要绑卡 / 要手机号验证 / 要实名护照 / 要绑 Discord /",
             "要学生认证这些硬门槛。地区、配置、续期以官网写明的为准。",
             "候选通过预检不等于手机实测能用 —— 仍以 Wang 手机实测为准。",
             "只有出现新候选时本文件才会更新；文件变化 = 有新线索。",
             ""]
    if not leads:
        lines.append("暂无新候选。")
        lines.append("")
    for lead in leads:
        d = lead.get("details", {})
        lines.append("## %s — %s" % (lead["date"] or "undated",
                                     lead["id"]))
        lines.append("")
        lines.append("- 来源：%s" % lead["url"])
        lines.append("- 官网：%s" % lead.get("homepage", ""))
        lines.append("- 预检：%s" % lead["reason"])
        lines.append("- 地区：%s" % d.get("region", "unknown"))
        lines.append("- 配置：%s" % (d.get("specs") or "官网未明示"))
        if d.get("renewal"):
            lines.append("- 续期：%s" % d["renewal"])
        if d.get("notes"):
            lines.append("- 注意：%s" % "、".join(d["notes"]))
        lines.append("- 摘要：%s" % lead["text"][:400])
        lines.append("")
    lines.append(KNOWN_LEADS_BASELINE)
    lines.append("更新时间（UTC）：%s" % now_iso())
    lines.append("")
    return "\n".join(lines)


def main():
    state = load_state()
    seen = set(state.get("seen_ids", []))
    leads = state.get("leads", [])
    pending = state.get("pending", [])
    # Fresh sources map each run (do not carry over removed sources).
    sources = {}
    new_leads = []

    def handle_post(p, source):
        if p["id"] in seen:
            return
        seen.add(p["id"])
        ok, reason = is_paper_candidate(p["text"])
        if not ok:
            return
        homepage = p.get("homepage") or extract_homepage(p["text"]) \
            or extract_homepage(p["url"])
        if not homepage:
            pending.append({"id": p["id"], "date": p["date"],
                            "url": p["url"], "reason":
                            "paper match but no homepage URL in post",
                            "text": p["text"][:200]})
            return
        ok2, details, fail = precheck_homepage(homepage)
        if not ok2:
            pending.append({"id": p["id"], "date": p["date"],
                            "url": p["url"], "homepage": homepage,
                            "reason": "pre-check failed: %s" % fail,
                            "text": p["text"][:200]})
            return
        lead = dict(p, reason="pre-checked: %s" % reason,
                    source=source, homepage=homepage, details=details)
        leads.append(lead)
        new_leads.append(lead)

    # Source order: X first (main source), GitHub fallback, then the
    # forums. No Telegram (dropped 2026-12-01 by Wang).
    for name, fn in (("x", scan_x),
                     ("github", scan_github),
                     ("let-rss", scan_let_rss),
                     ("nodeseek", lambda: scan_discourse_latest(
                         NODESEEK_LATEST, "nodeseek")),
                     ("linuxdo", lambda: scan_discourse_latest(
                         LINUXDO_LATEST, "linuxdo"))):
        status, posts = fn()
        sources[name] = {"status": status, "checked_utc": now_iso(),
                         "posts_seen": len(posts)}
        for p in posts:
            handle_post(p, name)

    pages, stock_leads = check_watched_pages(state.get("pages", {}))
    sources["watched-pages"] = {"status": "ok",
                                "checked_utc": now_iso(),
                                "posts_seen": len(pages)}
    for lead in stock_leads:
        if lead["id"] in seen:
            continue
        seen.add(lead["id"])
        leads.append(lead)
        new_leads.append(lead)

    # Keep state bounded.
    state["seen_ids"] = sorted(seen)[-2000:]
    state["sources"] = sources
    state["leads"] = leads[-50:]
    state["pending"] = pending[-100:]
    state["pages"] = pages
    state["last_checked_utc"] = now_iso()
    state["new_leads_this_run"] = len(new_leads)
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)

    if new_leads:
        with open(LEADS_FILE, "w", encoding="utf-8") as f:
            f.write(render_leads(leads))
        print("NEW LEADS: %d" % len(new_leads))
        for lead in new_leads:
            print(" - %s %s" % (lead["id"], lead["url"]))
    else:
        print("no new leads")
    for name, info in sources.items():
        print("%s: %s (%s posts)" % (name, info["status"],
                                     info["posts_seen"]))


if __name__ == "__main__":
    main()
