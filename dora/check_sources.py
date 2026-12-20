#!/usr/bin/env python3
"""Dora source liveness check. Runs ONLY in GitHub Actions (never in Muse VM:
each source domain would trigger a user approval prompt there).

Tri-state verdict per site:
  alive     - CMS returns non-empty class/list, or script fetched + upstream up
  dead      - provably dead, confirmed on a second pass (404/410, CMS 200 but
              empty class/list on both actions, DNS failure / refused)
  uncertain - timeout / TLS / 403 / 429 / 5xx / IncompleteRead-unparsable /
              US-egress geo-block suspects. KEPT, counted separately.
Only 'dead' sites are pruned. Sanity gate: kept<300 or removed>50% => no
output config written, exit 2 (report still written).
"""
import json, re, ssl, sys, threading
import urllib.request, urllib.error, http.client, socket
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlparse, quote

HERE = Path(__file__).resolve().parent
OUT = HERE / "output"
SRC_URL = ("https://445569.pages.dev/https://raw.githubusercontent.com/"
           "wliqi495-create/jaychou123/refs/heads/main/yingshi/test1.json")
UA = {"User-Agent": "Mozilla/5.0 (Linux; Android 9; TV) AppleWebKit/537.36 "
                    "Chrome/120 Safari/537.36"}
CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE

# fetch result: (status|None, body, err_kind, err_detail)
# err_kind: '' | 'partial' | 'dns' | 'refused' | 'timeout' | 'tls' | 'other'
def fetch(url, timeout=10, read=262144):
    url = quote(url.strip(), safe=":/?#[]@!$&'()*+,;=~%")
    req = urllib.request.Request(url, headers=UA)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
            return r.status, r.read(read), "", ""
    except http.client.IncompleteRead as e:
        return 200, e.partial or b"", "partial", "IncompleteRead"
    except urllib.error.HTTPError as e:
        try:
            body = e.read(read)
        except http.client.IncompleteRead as ie:
            body = ie.partial or b""
        except Exception:
            body = b""
        return e.code, body, "", f"HTTP {e.code}"
    except (socket.gaierror,) as e:
        return None, b"", "dns", f"DNS {e}"[:120]
    except ConnectionRefusedError as e:
        return None, b"", "refused", f"refused {e}"[:120]
    except (TimeoutError, socket.timeout) as e:
        return None, b"", "timeout", f"timeout {e}"[:120]
    except ssl.SSLError as e:
        return None, b"", "tls", f"TLS {e}"[:120]
    except urllib.error.URLError as e:
        r = e.reason
        if isinstance(r, socket.gaierror):
            return None, b"", "dns", f"DNS {r}"[:120]
        if isinstance(r, ConnectionRefusedError):
            return None, b"", "refused", f"refused {r}"[:120]
        if isinstance(r, (TimeoutError, socket.timeout)):
            return None, b"", "timeout", f"timeout {r}"[:120]
        if isinstance(r, ssl.SSLError):
            return None, b"", "tls", f"TLS {r}"[:120]
        return None, b"", "other", f"{type(r).__name__}: {r}"[:120]
    except Exception as e:
        return None, b"", "other", f"{type(e).__name__}: {e}"[:120]

_cache, _lock = {}, threading.Lock()
def cached_fetch(url, timeout, read=262144):
    key = (url, read)
    with _lock:
        if key in _cache:
            return _cache[key]
    res = fetch(url, timeout, read)
    # only cache definitive answers; transient errors get a fresh try on pass 2
    if res[0] is not None and res[2] != "partial":
        with _lock:
            _cache[key] = res
    return res

def reachable(url, timeout=10):
    """-> (verdict, detail) for a plain URL that should answer."""
    status, body, kind, err = cached_fetch(url, timeout, 16384)
    if status is not None:
        if status in (404, 410):
            return "dead", f"HTTP {status}"
        if status in (403, 429) or status >= 500:
            return "uncertain", f"HTTP {status} (server up, egress may be blocked)"
        return "alive", f"HTTP {status}"
    if kind in ("dns", "refused"):
        return "dead", err
    return "uncertain", err

def fetch_script(url, timeout=12):
    """-> (verdict, text_or_detail). gh-proxy mirror stripped to raw github."""
    url = url.replace("https://gh-proxy.org/https://", "https://")
    status, body, kind, err = cached_fetch(url, timeout, 524288)
    if status == 200 and body:
        return "alive", body.decode("utf-8", "replace")
    if status in (404, 410):
        return "dead", f"script HTTP {status}"
    if status is not None:
        return "uncertain", f"script HTTP {status}"
    if kind in ("dns", "refused"):
        return "dead", f"script {err}"
    return "uncertain", f"script {err}"

SKIP = ("github", "gh-proxy", "raw.githubusercontent", "w3.org", "example.",
        "schemas.", "localhost", "127.0.0.1", "gstatic", "googleapis",
        "cloudflare.com", "jsdelivr", "unpkg", "jquery", "baidu.com",
        "mozilla", "wikipedia", "python.org")
def upstreams(text):
    out = []
    for m in re.finditer(r"""['\"](https?://[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}(?::\d+)?(?:/[^'\"\\ ]*)?)['\"]""", text):
        u = m.group(1).rstrip("/\\")
        host = urlparse(u).netloc.lower()
        if host and not any(s in host for s in SKIP) and u not in out:
            out.append(u)
    pref = []
    for m in re.finditer(r"""(?:host|base_?url|baseUrl|api_?url|site|domain)\s*[:=]\s*['\"](https?://[^'\"]+)['\"]""", text, re.I):
        u = m.group(1).rstrip("/\\")
        if u in out and u not in pref:
            pref.append(u)
    return pref + [u for u in out if u not in pref]

def clean_template(url):
    return re.sub(r"\{[^}]*\}", "1", url).split(";;")[0]

def test_cms(api, timeout=10):
    """Type 0/1/4 CMS: must return non-empty class or list (empty = TV shows
    empty categories). Empty on BOTH actions = dead; anything ambiguous =
    uncertain."""
    sep = "&" if "?" in api else "?"
    verdicts, details = [], []
    for action in ("ac=list", "ac=videolist&pg=1"):
        status, body, kind, err = fetch(api + sep + action, timeout)
        if status == 200 and body:
            try:
                d = json.loads(body.decode("utf-8", "replace"))
                if isinstance(d, dict) and (d.get("class") or d.get("list")):
                    return "alive", f"cms {action} class={len(d.get('class') or [])} list={len(d.get('list') or [])}"
                verdicts.append("dead"); details.append(f"{action} empty class/list")
                continue
            except Exception:
                t = body.decode("utf-8", "replace")
                if any(k in t for k in ("<vod", "<class", "vod_id", "type_id")):
                    return "alive", f"cms {action} xml/markers"
                # partial/unparsable body: cannot prove empty
                verdicts.append("uncertain")
                details.append(f"{action} HTTP200 unparsable {len(body)}B kind={kind}")
                continue
        if status in (404, 410):
            verdicts.append("dead"); details.append(f"{action} HTTP {status}")
        elif status is not None:
            verdicts.append("uncertain"); details.append(f"{action} HTTP {status}")
        elif kind in ("dns", "refused"):
            verdicts.append("dead"); details.append(f"{action} {err}")
        else:
            verdicts.append("uncertain"); details.append(f"{action} {err}")
    if all(v == "dead" for v in verdicts):
        return "dead", "cms " + "; ".join(details)
    return "uncertain", "cms " + "; ".join(details)

def test_script_site(script_url, timeout=12):
    verdict, res = fetch_script(script_url, timeout)
    if verdict != "alive":
        return verdict, res
    ups = upstreams(res)
    if not ups:
        return "uncertain", "script fetched, no upstream parsed (kept)"
    details, saw_uncertain = [], False
    for up in ups[:3]:
        v, detail = reachable(up, timeout)
        details.append(f"{up[:70]}->{detail}")
        if v == "alive":
            return "alive", "upstream " + details[-1]
        if v == "uncertain":
            saw_uncertain = True
    if saw_uncertain:
        return "uncertain", "upstreams unproven: " + "; ".join(details)
    return "dead", "upstreams dead: " + "; ".join(details)

def test_site(site, timeout=10):
    api = site.get("api", "") if isinstance(site.get("api"), str) else ""
    api = api.strip()
    ext = site.get("ext")
    if isinstance(ext, dict):
        for k in ("分类url", "主页url", "搜索url", "url"):
            v = ext.get(k)
            if isinstance(v, str) and v.startswith("http"):
                verdict, detail = reachable(clean_template(v), timeout)
                return verdict, f"ext.{k} -> {detail}"
        if isinstance(ext.get("json"), str) and ext["json"].startswith("http"):
            verdict, detail = reachable(ext["json"], timeout)
            return verdict, f"ext.json -> {detail}"
    script_url = None
    if isinstance(ext, str) and ext.startswith("http") and re.search(r"\.(py|js)(\?|$)", ext):
        script_url = ext
    elif api.startswith("http") and re.search(r"\.(py|js)(\?|$)", api):
        script_url = api
    elif isinstance(ext, str) and ext.startswith("http"):
        if re.search(r"\.(js|json|txt)(\?|$)", ext):
            return test_script_site(ext, timeout + 2)
        verdict, detail = reachable(ext, timeout)
        return verdict, f"ext -> {detail}"
    if script_url:
        return test_script_site(script_url, timeout + 2)
    if api.startswith("http"):
        if site.get("type") in (0, 1, 4):
            return test_cms(api, timeout)
        verdict, detail = reachable(api, timeout)
        return verdict, f"api -> {detail}"
    jar = site.get("jar", "")
    if isinstance(jar, str) and jar.startswith("http"):
        verdict, detail = reachable(jar.split(";md5;")[0], timeout)
        return verdict, f"csp jar -> {detail}"
    return "uncertain", "no testable URL (kept)"

ADULT_KW = ("成人", "黄色", "淫", "撸", "porn", "福利", "裸", "禁播", "色情",
            "av女", "91porn", "黄片", "骚", "欲望", "伦理", "妻", "母子", "姐弟")
def strip_prefix(n):
    return re.sub(r"^[🟢🟡](绿色|黄色)-", "", n)

def main():
    body, status, err = None, None, ""
    for _ in range(3):
        status, body, kind, err = fetch(SRC_URL, 30, 4_000_000)
        if status == 200 and body:
            try:
                src = json.loads(body)
                break
            except Exception as e:
                err = f"json parse {e}"
    else:
        print(f"FATAL source fetch status={status} err={err}")
        return 3
    sites = src["sites"]
    print(f"source sites={len(sites)} parses={len(src.get('parses', []))} "
          f"lives={len(src.get('lives', []))}", flush=True)

    classify = json.loads((HERE / "classify.json").read_text(encoding="utf-8"))
    gnames, ynames = set(classify["green"]), set(classify["yellow"])
    def color(s):
        n = strip_prefix(s["name"])
        if n in ynames:
            return "yellow"
        if n in gnames:
            return "green"
        return "yellow" if any(k in n.lower() for k in ADULT_KW) else "green"

    seen, uniq = set(), []
    for s in sites:
        ext = s.get("ext")
        k = (s.get("key"), s.get("api"),
             json.dumps(ext, ensure_ascii=False, sort_keys=True)
             if isinstance(ext, dict) else ext)
        if k in seen:
            continue
        seen.add(k); uniq.append(s)
    print(f"after exact dedupe={len(uniq)}", flush=True)

    with ThreadPoolExecutor(max_workers=24) as ex:
        results = list(ex.map(lambda s: test_site(s, 10), uniq))
    # second pass: every 'dead' candidate must die again, slower, fresh fetch
    dead_idx = [i for i, (v, _) in enumerate(results) if v == "dead"]
    print(f"pass1 alive={sum(1 for v,_ in results if v=='alive')} "
          f"dead-candidates={len(dead_idx)} "
          f"uncertain={sum(1 for v,_ in results if v=='uncertain')}", flush=True)
    if dead_idx:
        with ThreadPoolExecutor(max_workers=8) as ex:
            recheck = list(ex.map(lambda i: test_site(uniq[i], 16), dead_idx))
        for i, (v, d) in zip(dead_idx, recheck):
            if v != "dead":
                results[i] = (v, f"pass1 dead, pass2 {v}: {d}")
            else:
                results[i] = ("dead", f"confirmed x2: {d}")

    kept = [(s, v, d) for s, (v, d) in zip(uniq, results) if v != "dead"]
    removed = [(s, d) for s, (v, d) in zip(uniq, results) if v == "dead"]
    uncertain = [(s, d) for s, v, d in kept if v == "uncertain"]
    green = [s for s, _, _ in kept if color(s) == "green"]
    yellow = [s for s, _, _ in kept if color(s) == "yellow"]
    print(f"kept={len(kept)} (alive={len(kept)-len(uncertain)} "
          f"uncertain-kept={len(uncertain)}) green={len(green)} "
          f"yellow={len(yellow)} removed={len(removed)}", flush=True)
    for s, d in removed:
        print(f"DEAD [{color(s)}] {s['name']} :: {d}", flush=True)

    OUT.mkdir(parents=True, exist_ok=True)
    sane = len(kept) >= 300 and len(removed) <= len(uniq) // 2
    report = {"source": SRC_URL, "source_sites": len(sites),
              "deduped": len(uniq), "kept": len(kept),
              "alive": len(kept) - len(uncertain),
              "uncertain_kept": len(uncertain),
              "green": len(green), "yellow": len(yellow),
              "removed": len(removed), "sane": sane,
              "removed_sites": [{"name": s["name"], "color": color(s),
                                 "detail": d} for s, d in removed],
              "uncertain_sites": [{"name": s["name"], "color": color(s),
                                   "detail": d} for s, d in uncertain]}
    (OUT / "report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    summary = (f"# Dora source check\n\n- source sites: {len(sites)}\n"
               f"- deduped: {len(uniq)}\n- kept: {len(kept)} "
               f"(alive {len(kept)-len(uncertain)}, uncertain-kept {len(uncertain)})\n"
               f"- green: {len(green)} / yellow: {len(yellow)}\n"
               f"- removed (confirmed dead x2): {len(removed)}\n"
               f"- sane: {sane}\n")
    (OUT / "summary.md").write_text(summary, encoding="utf-8")
    print(summary)
    if not sane:
        print("SANITY ABORT: kept<300 or removed>50%, no config written")
        return 2

    base = json.loads((HERE / "base.json").read_text(encoding="utf-8"))
    def prefixed(lst, prefix):
        out = []
        for s in lst:
            s2 = dict(s)
            s2["name"] = prefix + strip_prefix(s["name"])
            out.append(s2)
        return out
    note = (f"绿色{len(green)}+黄色{len(yellow)}合并单链接，绿色在前黄色在后，"
            f"名称前缀区分。GitHub Actions 脚本测源剔除确认死源{len(removed)}个，"
            f"测不准保留{len(uncertain)}个。导入代理关，导入后开。")
    common = {**base, "version": 9, "spider": src.get("spider"),
              "parses": src.get("parses", []),
              "ads": src.get("ads", base.get("ads", [])),
              "wallpaper": src.get("wallpaper", base.get("wallpaper", ""))}
    all_data = {"_note": note, **common,
                "sites": prefixed(green, "🟢绿色-") + prefixed(yellow, "🟡黄色-"),
                "lives": src.get("lives", [])}
    for name, data in (("dora-all.json", all_data),
                       ("dora-remote.json", all_data),
                       ("dora-green.json",
                        {"_note": note, **common,
                         "sites": prefixed(green, "🟢绿色-")}),
                       ("dora-yellow.json",
                        {"_note": note, **common,
                         "sites": prefixed(yellow, "🟡黄色-")})):
        (OUT / name).write_text(json.dumps(data, ensure_ascii=False),
                                encoding="utf-8")
        print(name, len(data["sites"]))
    return 0

if __name__ == "__main__":
    sys.exit(main())
