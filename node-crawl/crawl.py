#!/usr/bin/env python3
"""Crawl public Telegram channel previews (t.me/s/<name>, no login),
extract proxy links, TCP-test them here (GitHub Actions runner),
keep fastest 20, write Shadowrocket base64 sub + Clash yaml + status.json.
Public nodes die in minutes; this runs every 30 min externally.
TCP-alive on a datacenter runner != fast on Wang's home Telecom Wi-Fi.
"""
import base64, concurrent.futures, html, json, re, socket, time
import urllib.request, urllib.parse, os, datetime

# Chinese aggregator subscriptions first: these pool airport-shared /
# Chinese-site nodes aimed at China users (haiwanai claims local test,
# HDYOU has a domestic cn_allowlist probe). Iranian/global Telegram
# channels below pool nodes for Iran censorship -- datacenter-alive
# there timed out in China (Wang test 2026-12-23: 1/20, then 0/2).
SUB_SOURCES = [
    "https://raw.githubusercontent.com/haiwanai/free-nodes/main/sub.txt",
    "https://raw.githubusercontent.com/HDYOU/porxy/main/combine.base64",
    "https://raw.githubusercontent.com/ripaojiedian/freenode/main/sub",
    "https://raw.githubusercontent.com/DaBao-Lee/V2RayN-NodeShare/main/base64",
]
CHANNELS = [
    "MsV2ray","DailyV2RY","FreakConfig","ServerNett","proxystore11",
    "v2rayng_org","V2rayNGvpni","FreeVlessVpn","ShadowsocksM","VmessProtocol",
    "Easy_Free_VPN","V2RAY_VMESS_free","v2ray_for_free","FreeV2rays","DigiV2ray",
    "v2RayChannel","config_v2ray","FreeNet1500","V2RayOxygen","God_CONFIG",
    "forwardv2ray","VlessConfig","V2pedia","PrivateVPNs","DirectVPN",
    "freekankan","baipiaoqun",
    # extra CDN / Asia-leaning sources (dead ones just return empty)
    "FreeV2rayNG","ConfigV2rayNG","ShadowProxy66","V2rayNG_Matsuri",
    "vmessk","FreeVless","vless_vmess","trojan_vpn","Hy2Config",
]
LINK_RE = re.compile(r'(?:vless|vmess|trojan|ss|hysteria2|hy2|tuic)://[^\s<>"\'\)\]]+')
ASIA = re.compile(r'hong\s*kong|hk|japan|tokyo|osaka|singapore|korea|seoul|taiwan|taipei|香港|日本|新加坡|韩国|台湾', re.I)
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
os.makedirs(OUT, exist_ok=True)

def fetch(ch):
    req = urllib.request.Request(f"https://t.me/s/{ch}",
        headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return ch, r.read().decode("utf-8", "ignore")
    except Exception as e:
        return ch, ""

def parse_hostport(link):
    try:
        if link.startswith("vmess://"):
            raw = link[8:].split("#")[0]
            raw += "=" * (-len(raw) % 4)
            d = json.loads(base64.b64decode(raw))
            return d.get("add"), int(d.get("port"))
        u = urllib.parse.urlparse(link)
        return u.hostname, u.port
    except Exception:
        return None, None

IP_RE = re.compile(r'^\d{1,3}(\.\d{1,3}){3}$|^\[?[0-9a-fA-F]*:[0-9a-fA-F:]+\]?$')
WEST = re.compile(r'united states|usa|america|united kingdom|london|germany|frankfurt|netherlands|france|canada|australia|美国|英国|德国|荷兰|法国|加拿大', re.I)

def china_ok(link):
    """Wang field test 2026-12-23: 20 kept, only 1 worked in China
    (vless+ws+tls via CDN, 249ms); bare ss/vmess US/EU direct all timed
    out. Datacenter-alive != China-reachable. Keep only what plausibly
    connects from China: vless/vmess ws+tls (CDN), trojan+tls on a
    domain, hysteria2. Drop bare ss, bare vmess/vless, direct-IP nodes.
    Returns (keep, asia_score) asia_score 0=Asia-named first."""
    try:
        proto = link.split("://")[0].lower()
        name = urllib.parse.unquote(link.split("#", 1)[1]) if "#" in link else ""
        asia = 0 if ASIA.search(name) else 1
        if proto == "tuic":
            return False, asia
        if proto == "ss":
            # Airport Asia ss on a domain often works in China; bare
            # west ss does not. Keep Asia-named domain ss only.
            u = urllib.parse.urlparse(link)
            host = u.hostname or ""
            return (asia == 0 and bool(host) and not IP_RE.match(host)), asia
        if proto == "vmess":
            raw = link[8:].split("#")[0]
            raw += "=" * (-len(raw) % 4)
            d = json.loads(base64.b64decode(raw))
            host = str(d.get("add", ""))
            if d.get("net") in ("ws", "grpc") and d.get("tls") == "tls" \
                    and not IP_RE.match(host):
                return True, asia
            return False, asia
        u = urllib.parse.urlparse(link)
        q = dict(urllib.parse.parse_qsl(u.query))
        host = u.hostname or ""
        if proto in ("vless",):
            if q.get("type") in ("ws", "grpc") \
                    and q.get("security") in ("tls", "reality") \
                    and not IP_RE.match(host):
                return True, asia
            # reality over tcp on a domain also often survives
            if q.get("security") == "reality" and not IP_RE.match(host):
                return True, asia
            return False, asia
        if proto == "trojan":
            return (not IP_RE.match(host)), asia
        if proto in ("hysteria2", "hy2"):
            # UDP direct: only Asia-named or domain hosts, no west IPs
            if IP_RE.match(host) and (asia or WEST.search(name)):
                return False, asia
            return True, asia
        return False, asia
    except Exception:
        return False, 1

def tcp_test(item):
    link, host, port = item
    if not host or not port:
        return None
    t0 = time.time()
    try:
        with socket.create_connection((host, port), timeout=4):
            ms = int((time.time() - t0) * 1000)
        return (ms, link)
    except Exception:
        return None

def rename(link, name):
    if link.startswith("vmess://"):
        try:
            raw = link[8:].split("#")[0]
            raw += "=" * (-len(raw) % 4)
            d = json.loads(base64.b64decode(raw)); d["ps"] = name
            return "vmess://" + base64.b64encode(json.dumps(d).encode()).decode()
        except Exception:
            return link
    return link.split("#")[0] + "#" + urllib.parse.quote(name)

def clash_entry(link, name):
    """Best-effort Clash proxy dict as yaml lines; None if unsupported."""
    try:
        if link.startswith("ss://"):
            body = link[5:].split("#")[0].split("?")[0]
            if "@" in body:
                cred, hp = body.rsplit("@", 1)
                try:
                    cred += "=" * (-len(cred) % 4)
                    cred = base64.urlsafe_b64decode(cred).decode()
                except Exception:
                    cred = urllib.parse.unquote(cred)
                method, pwd = cred.split(":", 1)
                host, port = hp.rsplit(":", 1)
            else:
                body += "=" * (-len(body) % 4)
                dec = base64.urlsafe_b64decode(body).decode()
                cred, hp = dec.rsplit("@", 1)
                method, pwd = cred.split(":", 1)
                host, port = hp.rsplit(":", 1)
            return [f'  - name: "{name}"', "    type: ss", f"    server: {host}",
                    f"    port: {port}", f"    cipher: {method}",
                    f'    password: "{pwd}"', "    udp: true"]
        u = urllib.parse.urlparse(link)
        q = dict(urllib.parse.parse_qsl(u.query))
        if link.startswith("trojan://"):
            return [f'  - name: "{name}"', "    type: trojan", f"    server: {u.hostname}",
                    f"    port: {u.port}", f'    password: "{urllib.parse.unquote(u.username or "")}"',
                    f"    sni: {q.get('sni', u.hostname)}", "    udp: true",
                    "    skip-cert-verify: true"]
        if link.startswith("vless://"):
            lines = [f'  - name: "{name}"', "    type: vless", f"    server: {u.hostname}",
                     f"    port: {u.port}", f"    uuid: {u.username}", "    udp: true",
                     f"    tls: {'true' if q.get('security') in ('tls','reality') else 'false'}",
                     f"    servername: {q.get('sni', u.hostname)}",
                     f"    network: {q.get('type','tcp')}"]
            if q.get("type") == "ws":
                lines += ["    ws-opts:", f"      path: {q.get('path','/')}",
                          "      headers:", f"        Host: {q.get('host', u.hostname)}"]
            if q.get("security") == "reality":
                lines += ["    reality-opts:", f"      public-key: {q.get('pbk','')}",
                          f"      short-id: {q.get('sid','')}",
                          f"    client-fingerprint: {q.get('fp','chrome')}"]
            return lines
        if link.startswith("vmess://"):
            raw = link[8:].split("#")[0]
            raw += "=" * (-len(raw) % 4)
            d = json.loads(base64.b64decode(raw))
            lines = [f'  - name: "{name}"', "    type: vmess", f"    server: {d['add']}",
                     f"    port: {d['port']}", f"    uuid: {d['id']}",
                     f"    alterId: {d.get('aid',0)}", "    cipher: auto", "    udp: true",
                     f"    tls: {'true' if d.get('tls')=='tls' else 'false'}",
                     f"    servername: {d.get('sni') or d.get('host') or d['add']}",
                     f"    network: {d.get('net','tcp')}"]
            if d.get("net") == "ws":
                lines += ["    ws-opts:", f"      path: {d.get('path','/')}",
                          "      headers:", f"        Host: {d.get('host') or d['add']}"]
            return lines
        if link.startswith("hysteria2://") or link.startswith("hy2://"):
            return [f'  - name: "{name}"', "    type: hysteria2", f"    server: {u.hostname}",
                    f"    port: {u.port}", f'    password: "{urllib.parse.unquote(u.username or "")}"',
                    f"    sni: {q.get('sni', u.hostname)}", "    skip-cert-verify: true"]
    except Exception:
        return None
    return None

def mihomo_test(candidates):
    """Real proxy test via mihomo core (method from nostalume/FreeNodes):
    download mihomo, load candidates, query delay API through each proxy.
    candidates: [(tcp_ms, link)] -> [(real_ms, link)] successes only.
    Returns None if mihomo unavailable (caller falls back to TCP ranking)."""
    import gzip, subprocess, tempfile
    try:
        req = urllib.request.Request(
            "https://api.github.com/repos/MetaCubeX/mihomo/releases/latest",
            headers={"User-Agent": "Mozilla/5.0"})
        rel = json.loads(urllib.request.urlopen(req, timeout=30).read())
        asset = next(a for a in rel["assets"]
                     if a["name"].startswith("mihomo-linux-amd64-v")
                     and a["name"].endswith(".gz") and "compatible" not in a["name"])
        tmp = tempfile.mkdtemp()
        gz = os.path.join(tmp, "m.gz"); exe = os.path.join(tmp, "mihomo")
        urllib.request.urlretrieve(asset["browser_download_url"], gz)
        open(exe, "wb").write(gzip.open(gz, "rb").read())
        os.chmod(exe, 0o755)
        entries = []
        for i, (ms, link) in enumerate(candidates):
            e = clash_entry(link, f"t{i}")
            if e:
                entries.append((i, e))
        if not entries:
            return None
        cfg = ["mixed-port: 17890", "external-controller: 127.0.0.1:19090",
               "mode: global", "log-level: silent", "proxies:"]
        for _, e in entries:
            cfg += e
        cfg += ["proxy-groups:", "  - name: PROXY", "    type: select", "    proxies:"]
        cfg += [f'      - "t{i}"' for i, _ in entries]
        cfg += ["rules:", "  - MATCH,PROXY"]
        cfgp = os.path.join(tmp, "config.yaml")
        open(cfgp, "w").write("\n".join(cfg) + "\n")
        for _ in range(20):
            t = subprocess.run([exe, "-d", tmp, "-f", cfgp, "-t"],
                               capture_output=True, text=True, timeout=30)
            if t.returncode == 0:
                break
            m = re.search(r"proxy (\d+):", t.stdout + t.stderr)
            if not m or int(m.group(1)) >= len(entries):
                raise RuntimeError("mihomo config test: " + (t.stdout + t.stderr)[-500:])
            entries.pop(int(m.group(1)))
            cfg = ["mixed-port: 17890", "external-controller: 127.0.0.1:19090",
                   "mode: global", "log-level: silent", "proxies:"]
            for _, e in entries:
                cfg += e
            cfg += ["proxy-groups:", "  - name: PROXY", "    type: select", "    proxies:"]
            cfg += [f'      - "t{i}"' for i, _ in entries]
            cfg += ["rules:", "  - MATCH,PROXY"]
            open(cfgp, "w").write("\n".join(cfg) + "\n")
        else:
            raise RuntimeError("mihomo config test: too many bad proxies")
        proc = subprocess.Popen([exe, "-d", tmp, "-f", cfgp],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            for _ in range(30):
                time.sleep(0.5)
                try:
                    urllib.request.urlopen("http://127.0.0.1:19090/version", timeout=2)
                    break
                except Exception:
                    pass
            def delay(i):
                url = (f"http://127.0.0.1:19090/proxies/t{i}/delay"
                       "?timeout=5000&url=https://www.gstatic.com/generate_204")
                try:
                    d = json.loads(urllib.request.urlopen(url, timeout=8).read())
                    return (d["delay"], candidates[i][1]) if d.get("delay") else None
                except Exception:
                    return None
            out = []
            with concurrent.futures.ThreadPoolExecutor(20) as ex:
                for r in ex.map(delay, [i for i, _ in entries]):
                    if r:
                        out.append(r)
            return out
        finally:
            proc.terminate()
    except Exception as e:
        print("mihomo test unavailable:", e)
        mihomo_test.last_error=str(e)[:500]
        return None

def main():
    links, chan_ok = {}, []
    with concurrent.futures.ThreadPoolExecutor(10) as ex:
        for ch, page in ex.map(fetch, CHANNELS):
            found = LINK_RE.findall(html.unescape(page))
            if found:
                chan_ok.append(ch)
            for l in found:
                l = l.rstrip(".,;")
                links.setdefault(l, ch)
    # merge Chinese aggregator subs (base64 or plain link lists)
    sub_ok = []
    for url in SUB_SOURCES:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            body = urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "ignore").strip()
            try:
                dec = base64.b64decode(body + "=" * (-len(body) % 4)).decode("utf-8", "ignore")
                if "://" in dec:
                    body = dec
            except Exception:
                pass
            found = LINK_RE.findall(html.unescape(body))
            if found:
                sub_ok.append(url.split("/")[3])
            for l in found:
                links.setdefault(l.rstrip(".,;"), "cn-sub")
        except Exception as e:
            print("sub source fail", url, e)
    items, dropped = [], 0
    for l in links:
        keep, _ = china_ok(l)
        if not keep:
            dropped += 1
            continue
        h, p = parse_hostport(l)
        if h and p:
            items.append((l, h, p))
    alive = []
    with concurrent.futures.ThreadPoolExecutor(60) as ex:
        for r in ex.map(tcp_test, items):
            if r:
                alive.append(r)
    # Asia-named first, then latency; real-proxy test top 120 via mihomo.
    # Fewer than 20 is fine: 5 that work in China beat 20 dead ones.
    alive.sort(key=lambda x: (china_ok(x[1])[1], x[0]))
    real = mihomo_test(alive[:120])
    if real:
        real.sort(key=lambda x: (china_ok(x[1])[1], x[0]))
        top, tested = real[:10], "mihomo-real-proxy"
    else:
        top, tested = alive[:10], "tcp-only-fallback"
    named, clash = [], []
    for i, (ms, link) in enumerate(top, 1):
        proto = link.split("://")[0]
        name = f"爬节点{i:02d}-{proto}-{ms}ms"
        named.append(rename(link, name))
        e = clash_entry(link, name)
        if e:
            clash.append((name, e))
    sub = base64.b64encode("\n".join(named).encode()).decode()
    open(os.path.join(OUT, "sub.txt"), "w").write(sub)
    y = ["proxies:"]
    for _, e in clash:
        y += e
    y += ["proxy-groups:", "  - name: PROXY", "    type: select", "    proxies:"]
    y += [f'      - "{n}"' for n, _ in clash] + ["      - DIRECT", "rules:", "  - MATCH,PROXY"]
    open(os.path.join(OUT, "clash.yaml"), "w").write("\n".join(y) + "\n")
    status = {
        "updated_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "sub_sources_ok": sub_ok, "channels_tried": CHANNELS, "channels_with_nodes": chan_ok,
        "found": len(links), "parsed": len(items), "alive": len(alive),
        "dropped_not_china_ok": dropped,
        "rule": "vless/vmess ws+tls CDN, trojan+tls domain, hysteria2; no bare ss/vmess, no direct-IP west nodes; Asia first",
        "tested": tested, "real_alive": len(real) if real else None,
        "mihomo_error": getattr(mihomo_test, "last_error", None),
        "kept": len(named),
        "kept_detail": [{"ms": ms, "proto": l.split("://")[0],
                         "asia": china_ok(l)[1] == 0,
                         "name": urllib.parse.unquote(l.split("#", 1)[1])[:60] if "#" in l else ""}
                        for ms, l in top],
        "note": "TCP-alive tested on GitHub Actions datacenter runner; home Telecom Wi-Fi evening performance may differ.",
    }
    open(os.path.join(OUT, "status.json"), "w").write(json.dumps(status, ensure_ascii=False, indent=1))
    print(json.dumps({k: status[k] for k in ("found","parsed","alive","kept","channels_with_nodes")}, ensure_ascii=False))

if __name__ == "__main__":
    main()
