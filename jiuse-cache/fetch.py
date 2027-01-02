#!/usr/bin/env python3
"""Jiuse cache fetcher: runs in GitHub Actions (different egress than
the Cloudflare Worker, whose shared exit the source rate-limited
since 2026-12-30). Slow sequential fetching, no hammering.
Writes cache.json {at,lists{path:{items,totalPages,totalVideos,
totalCapped}},details{id:{hls,cdns,likes,favorites,author,authorName}}}
"""
import json, re, sys, time, urllib.parse, urllib.request
from pathlib import Path

UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36'
BASE = 'https://jiuse.ai'
OUT = Path(__file__).resolve().parent / 'cache.json'

def get(p):
    req = urllib.request.Request(BASE + p, headers={'User-Agent': UA, 'Referer': BASE + '/'})
    with urllib.request.urlopen(req, timeout=20) as r:
        t = r.read().decode('utf-8', 'ignore')
    if len(t) < 2000:
        raise ValueError(f'{p} short {len(t)}')
    return t

def cards(html):
    out, seen = [], set()
    for m in re.finditer(r'href="/video/(view|viewhd)/([a-z0-9]+)"', html):
        vid = m.group(2)
        if vid in seen:
            continue
        lim = m.start() + 2600
        def find(s, start):
            i = html.find(s, start)
            return i if 0 <= i <= lim else -1
        ii = find('<img', m.start())
        if ii < 0: continue
        ai = find('alt="', ii)
        if ai < 0: continue
        ae = html.find('"', ai + 5)
        if ae < 0: continue
        si = find('src="', ae)
        if si < 0: continue
        se = html.find('"', si + 5)
        if se < 0: continue
        di = find('duration', se)
        if di < 0: continue
        dg = html.find('>', di); de = html.find('<', dg)
        if dg < 0 or de < 0: continue
        ui = find('作者:', de)
        if ui < 0: continue
        hi = find('href="/author/', ui)
        if hi < 0: continue
        he = html.find('"', hi + 14)
        if he < 0: continue
        ng = html.find('>', he); ne = html.find('</a>', ng)
        if ng < 0 or ne < 0: continue
        ti = find('<time', ne)
        if ti < 0: continue
        tg = html.find('>', ti); te = html.find('</time>', tg)
        if tg < 0 or te < 0: continue
        views = ''
        if html.startswith('&nbsp;|&nbsp;', te + 7):
            ve = html.find('<', te + 20)
            if ve > 0: views = html[te + 20:ve].strip()
        seen.add(vid)
        author_name = html[ng + 1:ne]
        if author_name == 'JIUSE': continue
        author = urllib.parse.unquote(html[hi + 14:he]).replace('+', ' ')
        out.append({'id': vid, 'hd': m.group(1) == 'viewhd', 'title': html[ai + 5:ae],
                    'img': html[si + 5:se], 'dur': html[dg + 1:de].strip(),
                    'author': author, 'authorName': author_name,
                    'date': html[tg + 1:te], 'views': views})
    return out

def total_pages(html):
    mx = 0
    for seg in re.findall(r'pagination-link.{0,300}', html, re.S):
        m = re.search(r'(?:&amp;|[?&])page=(\d+)"', seg) or re.search(r'/(\d+)"', seg)
        if m: mx = max(mx, int(m.group(1)))
    return mx

def total_videos(html):
    i = html.find('个视频')
    if i < 0: return 0
    m = re.search(r'([\d,]+)(\+)?\s*个视频', html[max(0, i - 40):i + 3])
    return int(m.group(1).replace(',', '')) if m else 0

def total_capped(html):
    i = html.find('个视频')
    return i >= 0 and bool(re.search(r'[\d,]+\+\s*个视频', html[max(0, i - 40):i + 3]))

def parse_avdt(h):
    m = re.search(r'\$avdt = (\{[^\n]*?\})\s*</script>', h) or re.search(r'\$avdt = (\{.*?\});', h, re.S)
    try:
        return json.loads(m.group(1)) if m else {}
    except Exception:
        return {}

def detail_author(h):
    ai = h.find('fa-user')
    if ai < 0: return None
    m = re.search(r'fa-user[\s\S]{0,200}?<a href="/author/([^"]+)">\s*([^<]+?)\s*</a>', h[ai:ai + 700])
    if not m: return None
    return {'author': urllib.parse.unquote(m.group(1)).replace('+', ' '), 'authorName': m.group(2).strip()}

CATS = {'home': '/', 'hot': '/video/category/hot-list', 'latest': '/video/category/latest',
        'month': '/video/category/top-list', 'favcat': '/video/category/most-favorite',
        'hd': '/video/category/hd', 'ori': '/video/category/ori',
        'long': '/video/category/long-list', 'nonpaid': '/video/category/nonpaid'}
KEYWORDS = ['熟女', '肥熟', '坦克', '熟妇', '人妻', '少妇']
# Rotating extras: one per run, slow batching (Wang: never hammer source)
EXTRA_KEYWORDS = ['熟妻', '妈妈', '阿姨', '大屁股', '肥臀', '巨乳', '丰满', '熟女老师']

def main():
    # Reuse old cache: keep lists/details, only fetch missing/new.
    old_lists, old_details = {}, {}
    if OUT.exists():
        try:
            oc = json.loads(OUT.read_text(encoding='utf-8'))
            old_lists, old_details = oc.get('lists') or {}, oc.get('details') or {}
        except Exception:
            pass
    slot = int(time.time() // (25 * 60))  # rotates extras each run
    lists, details, ids = dict(old_lists), dict(old_details), {}
    fetched = [0]
    def fetch_list(path):
        try:
            h = get(path)
            items = cards(h)[:24]
            if items:
                lists[path] = {'items': items, 'totalPages': total_pages(h),
                               'totalVideos': total_videos(h), 'totalCapped': total_capped(h)}
                for it in items:
                    ids.setdefault(it['id'], it)
                fetched[0] += 1
                print(path, len(items), flush=True)
            else:
                print(path, 'empty keep-old', flush=True)
        except Exception as e:
            print(path, 'ERR keep-old', e, flush=True)
        time.sleep(2.5)  # slow, anti rate-limit
    cat_bases = list(CATS.values())
    for base in cat_bases:
        for pg in (1, 2):
            fetch_list(base if pg == 1 else ('/video/%d' % pg if base == '/' else f'{base}/{pg}'))
    # rotating deep pages: one category pages 3-5 per run
    base = cat_bases[slot % len(cat_bases)]
    for pg in (3, 4, 5):
        fetch_list('/video/%d' % pg if base == '/' else f'{base}/{pg}')
    for kw in KEYWORDS:
        for sort in ('hot', 'new'):
            for pg in (1, 2):
                fetch_list('/search?keywords=' + urllib.parse.quote(kw) + f'&sort={sort}&page={pg}')
    # rotating: one extra keyword + page3 of one core keyword per run
    ekw = EXTRA_KEYWORDS[slot % len(EXTRA_KEYWORDS)]
    for sort in ('hot', 'new'):
        for pg in (1, 2):
            fetch_list('/search?keywords=' + urllib.parse.quote(ekw) + f'&sort={sort}&page={pg}')
    kw3 = KEYWORDS[slot % len(KEYWORDS)]
    for sort in ('hot', 'new'):
        fetch_list('/search?keywords=' + urllib.parse.quote(kw3) + f'&sort={sort}&page=3')
    print('unique ids', len(ids), 'old details', len(old_details), flush=True)
    # Only fetch details we do not already have; cap per run, slow.
    todo = [v for v in ids if v not in details][:120]
    ok = 0
    for vid in todo:
        try:
            h = get('/video/view/' + vid)
            d, ra = parse_avdt(h), detail_author(h)
            if d.get('hls') and d.get('cdns'):
                ready = False
                try:
                    req = urllib.request.Request('https://' + d['cdns'][0] + d['hls'],
                        headers={'User-Agent': UA, 'Referer': BASE + '/'})
                    with urllib.request.urlopen(req, timeout=10) as r:
                        pl = r.read().decode('utf-8', 'ignore')
                    ready = '#EXTM3U' in pl and '__vnotice' not in pl and len(pl) > 300
                except Exception:
                    pass
                details[vid] = {'hls': d['hls'], 'cdns': d['cdns'][:4], 'ready': ready,
                                'likes': d.get('likes') or 0, 'favorites': d.get('favorites') or 0,
                                'author': ra['author'] if ra else '',
                                'authorName': ra['authorName'] if ra else ''}
                ok += 1
        except Exception as e:
            print('detail', vid, 'ERR', e, flush=True)
        time.sleep(1.5)
    print('new details', ok, 'lists total', len(lists), 'details total', len(details), flush=True)
    if fetched[0] < 10:
        print('too little fresh data, keep old cache', flush=True)
        return 1
    OUT.write_text(json.dumps({'at': int(time.time() * 1000), 'lists': lists, 'details': details},
                              ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    return 0

if __name__ == '__main__':
    sys.exit(main())
