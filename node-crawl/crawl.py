#!/usr/bin/env python3
"""Crawl public Telegram channel previews (t.me/s/<name>, no login),
extract proxy links, TCP-test them here (GitHub Actions runner),
keep fastest 20, write Shadowrocket base64 sub + Clash yaml + status.json.
Public nodes die in minutes; this runs every 30 min externally.
TCP-alive on a datacenter runner != fast on Wang's home Telecom Wi-Fi.
"""
import base64, concurrent.futures, html, json, re, socket, time
import urllib.request, urllib.parse, os, datetime

CHANNELS = [
    "MsV2ray","DailyV2RY","FreakConfig","ServerNett","proxystore11",
    "v2rayng_org","V2rayNGvpni","FreeVlessVpn","ShadowsocksM","VmessProtocol",
    "Easy_Free_VPN","V2RAY_VMESS_free","v2ray_for_free","FreeV2rays","DigiV2ray",
    "v2RayChannel","config_v2ray","FreeNet1500","V2RayOxygen","God_CONFIG",
    "forwardv2ray","VlessConfig","V2pedia","PrivateVPNs","DirectVPN",
    "freekankan","baipiaoqun",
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
            body = link[5:].split("#")[0]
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
        if link.startswith("hysteria2://") or link.startswith("hy2://"):
            return [f'  - name: "{name}"', "    type: hysteria2", f"    server: {u.hostname}",
                    f"    port: {u.port}", f'    password: "{urllib.parse.unquote(u.username or "")}"',
                    f"    sni: {q.get('sni', u.hostname)}", "    skip-cert-verify: true"]
    except Exception:
        return None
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
    items = []
    for l in links:
        h, p = parse_hostport(l)
        if h and p:
            items.append((l, h, p))
    alive = []
    with concurrent.futures.ThreadPoolExecutor(60) as ex:
        for r in ex.map(tcp_test, items):
            if r:
                alive.append(r)
    # Asia-named first, then latency
    alive.sort(key=lambda x: (0 if ASIA.search(urllib.parse.unquote(x[1])) else 1, x[0]))
    top = alive[:20]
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
        "channels_tried": CHANNELS, "channels_with_nodes": chan_ok,
        "found": len(links), "parsed": len(items), "alive": len(alive),
        "kept": len(named),
        "kept_detail": [{"ms": ms, "proto": l.split("://")[0]} for ms, l in top],
        "note": "TCP-alive tested on GitHub Actions datacenter runner; home Telecom Wi-Fi evening performance may differ.",
    }
    open(os.path.join(OUT, "status.json"), "w").write(json.dumps(status, ensure_ascii=False, indent=1))
    print(json.dumps({k: status[k] for k in ("found","parsed","alive","kept","channels_with_nodes")}, ensure_ascii=False))

if __name__ == "__main__":
    main()
