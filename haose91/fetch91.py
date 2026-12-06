#!/usr/bin/env python3
"""Fetch 91porn.com video lists via URnetwork residential proxies and merge
with the 91porn.plus mirror data into haose91/data.json.

Sources (guest access, no login):
  - Main list  v.php?next=watch            cap 12 pages (288 videos)
  - Categories v.php?category=X            cap 12 pages each (288 each)
    X in hd, hot, long, longer, md, mf, ori, rf, tf, top
  - Search     search_result.php?search_id=T&search_type=search_videos
                                            cap 100 pages each (2400 each)
    Terms rotate across runs (RUN_INDEX env or day/hour) so coverage
    accumulates via merge (never delete).

Matching: each 91porn.com video is matched to the mirror (haose/data.json)
by normalized title. A match attaches the mirror's working play URL
(tm.losers.app m3u8), thumb, author, tags. Unmatched videos stay in the
list with no play URL (prompt on play, never deleted).

Proxy URLs come from URN_PROXY_URLS env (JSON list of proxy URLs, the
repo secret) or, for local testing, from ~/workspace/urnetwork/urnet-bank.jsonl.
Proxy URLs are NEVER printed.

Output: haose91/data.json (same schema as before), lists rebuilt with
newest-first default (the 'new' list is date-desc).
"""
import json, os, re, subprocess, sys, ast, time
from datetime import datetime, timedelta, timezone
from collections import Counter

UA = ('Mozilla/5.0 (Linux; Android 13; Xiaomi 13) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36')
BASE = 'https://91porn.com'
HERE = os.path.dirname(os.path.abspath(__file__))
MIRROR = os.environ.get('HAOSE91_MIRROR', os.path.join(HERE, '..', 'haose', 'data.json'))
PREV = os.environ.get('HAOSE91_PREV', os.path.join(HERE, 'data.json'))
OUT = os.environ.get('HAOSE91_OUT', os.path.join(HERE, 'data.json'))

CATS = ['hd', 'hot', 'long', 'longer', 'md', 'mf', 'ori', 'rf', 'tf', 'top']
SEARCH_TERMS = [
    '原创', '母狗', '少妇', '后入', '人妻', '内射', '极品', '熟女',
    '黑丝', '女友', '调教', '屁股', '老婆', '无套', '完整', '鸡巴',
    '巨乳', '骚逼', '大奶', '学生', '女大', '高潮', '老公', '反差',
    '肥臀', '身材', '露脸', '偷情', '丝袜', '口交', '骚货', '自拍',
    '整版', '姐姐', '大学', '第一', '爆操', '自慰', '单男', '酒店',
    '偷拍', '白虎', '嫩妹', '御姐', '萝莉', '空姐', '护士',
    '老师', '主播', '网红', '夫妻', '情侣', '户外', '车震', '野战',
    '按摩', '足交', '乳交', '双飞', '群交', '乱伦', '母子', '父女',
    '制服', '女仆', 'JK', 'COS', '喷水', '潮吹', '颜射', '口爆',
]
TERMS_PER_RUN = int(os.environ.get('HAOSE91_TERMS_PER_RUN', '6'))
PAGES_PER_TERM = int(os.environ.get('HAOSE91_PAGES_PER_TERM', '30'))
LIST_PAGES = int(os.environ.get('HAOSE91_LIST_PAGES', '12'))
CAT_PAGES = int(os.environ.get('HAOSE91_CAT_PAGES', '12'))


def load_proxies():
    urls = []
    env = os.environ.get('URN_PROXY_URLS', '')
    if env:
        try:
            data = json.loads(env)
            if isinstance(data, list):
                for item in data:
                    u = item.get('url') if isinstance(item, dict) else item
                    if isinstance(u, str) and u.startswith('http'):
                        urls.append(u)
            elif isinstance(data, str):
                urls = [x for x in data.split() if x.startswith('http')]
        except Exception:
            pass
    if not urls:
        bank = os.path.expanduser('~/workspace/urnetwork/urnet-bank.jsonl')
        if os.path.exists(bank):
            with open(bank) as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        d = json.loads(line)
                    except Exception:
                        continue
                    p = d.get('proxies')
                    if not p:
                        continue
                    if isinstance(p, str):
                        try:
                            p = ast.literal_eval(p)
                        except Exception:
                            continue
                    for item in p:
                        u = item.get('url') if isinstance(item, dict) else item
                        if isinstance(u, str) and u.startswith('http'):
                            urls.append(u)
    seen = set()
    out = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out


class Fetcher:
    def __init__(self, proxies):
        self.proxies = proxies
        self.idx = 0
        self.last_ok = -1  # sticky: try the last working proxy first

    def fetch(self, url, timeout=12):
        n = len(self.proxies)
        order = []
        if 0 <= self.last_ok < n:
            order.append(self.last_ok)
        for k in range(n):
            i = (self.idx + k) % n
            if i not in order:
                order.append(i)
        for attempt, pi in enumerate(order[:2]):
            proxy = self.proxies[pi]
            self.idx = (pi + 1) % n
            out = '/tmp/fetch91_page.html'
            try:
                r = subprocess.run(
                    ['curl', '-s', '-o', out, '-w', '%{http_code}',
                     '--max-time', str(timeout), '--proxy', proxy,
                     '-A', UA, '-H', 'Accept-Language: zh-CN,zh;q=0.9', url],
                    capture_output=True, text=True, timeout=timeout + 15)
                code = (r.stdout or '').strip()
                if code == '200':
                    with open(out, encoding='utf-8', errors='ignore') as f:
                        html = f.read()
                    if len(html) > 5000:
                        self.last_ok = pi
                        return html
            except Exception:
                continue
        return ''


def parse_list_page(html):
    items = []
    blocks = re.split(r'<div class="col-xs-12 col-sm-4', html)
    for b in blocks[1:]:
        m = re.search(r'view_video(?:_hd)?\.php\?viewkey=([A-Za-z0-9]+)', b)
        if not m:
            continue
        vk = m.group(1)
        tm = re.search(r'/thumb/(\d+)\.(?:jpg|jpeg|png|webp)', b)
        nid = tm.group(1) if tm else ''
        dm = re.search(r'<span class="duration">([^<]+)</span>', b)
        dur = (dm.group(1).strip() if dm else '')
        t = ''
        tmm = re.search(r'<span class="video-title[^>]*>(.*?)</span>', b, re.S)
        if tmm:
            t = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', '', tmm.group(1))).strip()
        if not t:
            bmm = re.search(r'<bdi>([^<]{2,120})</bdi>', b)
            if bmm:
                t = bmm.group(1).strip()
        if not t:
            continue
        am = re.search(r'添加时间:</span>\s*([^<]{1,40})', b)
        added = (am.group(1).strip() if am else '')
        vm = re.search(r'热度:</span>\s*([\d,]+)', b)
        views = int(vm.group(1).replace(',', '')) if vm else 0
        thm = re.search(r'(https?://[^\s"\'<>]+/thumb/\d+\.(?:jpg|jpeg|png|webp))', b)
        thumb = thm.group(1) if thm else ''
        items.append({'vk': vk, 'nid': nid, 't': t, 'd': dur,
                      'added': added, 'v': views, 'th': thumb})
    return items


def parse_added(added, now):
    added = (added or '').strip()
    m = re.match(r'(\d+)\s*分钟', added)
    if m:
        dt = now - timedelta(minutes=int(m.group(1)))
        return dt.strftime('%Y-%m-%d'), int(dt.timestamp())
    m = re.match(r'(\d+)\s*小时', added)
    if m:
        dt = now - timedelta(hours=int(m.group(1)))
        return dt.strftime('%Y-%m-%d'), int(dt.timestamp())
    m = re.match(r'(\d+)\s*天', added)
    if m:
        dt = now - timedelta(days=int(m.group(1)))
        return dt.strftime('%Y-%m-%d'), int(dt.timestamp())
    m = re.match(r'(\d+)\s*周', added)
    if m:
        dt = now - timedelta(weeks=int(m.group(1)))
        return dt.strftime('%Y-%m-%d'), int(dt.timestamp())
    m = re.match(r'(\d+)\s*月', added)
    if m:
        dt = now - timedelta(days=30 * int(m.group(1)))
        return dt.strftime('%Y-%m-%d'), int(dt.timestamp())
    m = re.match(r'(\d+)\s*年', added)
    if m:
        dt = now - timedelta(days=365 * int(m.group(1)))
        return dt.strftime('%Y-%m-%d'), int(dt.timestamp())
    m = re.match(r'(\d{4})-(\d{2})-(\d{2})', added)
    if m:
        try:
            dt = datetime(int(m.group(1)), int(m.group(2)), int(m.group(3)),
                          tzinfo=timezone.utc)
            return m.group(0), int(dt.timestamp())
        except Exception:
            pass
    return now.strftime('%Y-%m-%d'), int(now.timestamp())


def norm_title(t):
    t = (t or '').lower()
    t = re.sub(r'\[原创\]|\[91\]|【[^】]*】|\[[^\]]*\]', '', t)
    t = re.sub(r'[\s\-_·•,，。、；：！？!?.~～()（）《》「」『』\"\'/\\|]+', '', t)
    return t


def dur_to_mmss(d):
    d = (d or '').strip()
    parts = d.split(':')
    try:
        nums = [int(x) for x in parts]
    except Exception:
        return d
    if len(nums) == 3:
        h, m, s = nums
        if h == 0:
            return '%02d:%02d' % (m, s)
        return '%d:%02d:%02d' % (h, m, s)
    if len(nums) == 2:
        return '%02d:%02d' % (nums[0], nums[1])
    return d


def main():
    now = datetime.now(timezone.utc)
    proxies = load_proxies()
    print('proxies:', len(proxies), flush=True)
    if not proxies:
        print('ERROR: no proxies available', flush=True)
        return 2
    f = Fetcher(proxies)

    run_idx = int(os.environ.get('HAOSE91_RUN_INDEX', '0') or '0')
    if run_idx == 0 and not os.environ.get('HAOSE91_RUN_INDEX'):
        run_idx = now.hour * 2 + (now.minute // 30)
    n_terms = len(SEARCH_TERMS)
    start = (run_idx * TERMS_PER_RUN) % n_terms
    terms = [SEARCH_TERMS[(start + i) % n_terms] for i in range(TERMS_PER_RUN)]
    print('run_index:', run_idx, 'terms:', terms, flush=True)

    found = {}
    from urllib.parse import quote

    def collect(url, label):
        html = f.fetch(url)
        if not html:
            print('  %s: FETCH FAIL' % label, flush=True)
            return []
        items = parse_list_page(html)
        for it in items:
            found.setdefault(it['vk'], it)
        print('  %s: %d videos' % (label, len(items)), flush=True)
        return items

    print('main list:', flush=True)
    for p in range(1, LIST_PAGES + 1):
        collect('%s/v.php?next=watch&page=%d' % (BASE, p), 'main p%d' % p)

    print('categories:', flush=True)
    for cat in CATS:
        for p in range(1, CAT_PAGES + 1):
            collect('%s/v.php?category=%s&viewtype=basic&page=%d' % (BASE, cat, p),
                    '%s p%d' % (cat, p))

    print('search:', flush=True)
    for term in terms:
        for p in range(1, PAGES_PER_TERM + 1):
            items = collect(
                '%s/search_result.php?search_id=%s&search_type=search_videos&page=%d'
                % (BASE, quote(term), p),
                'search %s p%d' % (term, p))
            if not items:
                break

    print('91porn.com unique videos fetched:', len(found), flush=True)

    mirror = {}
    mirror_by_title = {}
    if os.path.exists(MIRROR):
        try:
            md = json.load(open(MIRROR, encoding='utf-8'))
            mirror = md.get('videos', {})
            for mid, mv in mirror.items():
                nt = norm_title(mv.get('t', ''))
                if nt:
                    mirror_by_title.setdefault(nt, []).append(mid)
            print('mirror videos:', len(mirror), flush=True)
        except Exception as e:
            print('mirror load failed:', e, flush=True)
    else:
        print('mirror file not found:', MIRROR, flush=True)

    prev = {}
    prev_meta = {}
    if os.path.exists(PREV):
        try:
            pd = json.load(open(PREV, encoding='utf-8'))
            prev = pd.get('videos', {})
            prev_meta = {k: v for k, v in pd.items() if k != 'videos'}
            print('prev haose91 videos:', len(prev), flush=True)
        except Exception as e:
            print('prev load failed:', e, flush=True)

    merged = dict(prev)
    n_new = n_matched = n_unmatched = n_updated = 0
    for vk, it in found.items():
        key = 'vk_' + vk
        nt = norm_title(it['t'])
        mid = None
        if nt and nt in mirror_by_title:
            mid = mirror_by_title[nt][0]
        dt, ts = parse_added(it.get('added', ''), now)
        dur = dur_to_mmss(it.get('d', ''))
        if mid and mid in mirror:
            mv = mirror[mid]
            if mid not in merged:
                merged[mid] = mv
                n_new += 1
            else:
                if mv.get('m'):
                    merged[mid]['m'] = mv['m']
                n_updated += 1
            n_matched += 1
        else:
            if key not in merged:
                merged[key] = {
                    't': it['t'], 'a': '', 'd': dur, 'v': it.get('v', 0),
                    'th': it.get('th', ''), 'dt': dt, 'm': '',
                    'tg': [], 'ts': ts, 'vk': vk,
                }
                n_new += 1
            n_unmatched += 1

    print('matched to mirror (play URL): %d, unmatched (no URL yet): %d, '
          'new entries: %d, updated: %d' % (n_matched, n_unmatched, n_new, n_updated), flush=True)
    print('merged total:', len(merged), flush=True)
    with_m = sum(1 for v in merged.values() if v.get('m'))
    print('merged with play URL:', with_m, 'without:', len(merged) - with_m, flush=True)

    ids = list(merged.keys())

    def by_new(v):
        return (merged[v].get('dt', ''), merged[v].get('ts', 0),
                merged[v].get('v', 0))

    def by_hot(v):
        return (merged[v].get('v', 0), merged[v].get('ts', 0))

    new_list = sorted(ids, key=by_new, reverse=True)[:1000]
    hot_list = sorted(ids, key=by_hot, reverse=True)[:500]
    month_prefix = now.strftime('%Y-%m')
    month_list = sorted(
        [v for v in ids if (merged[v].get('dt', '') or '').startswith(month_prefix)],
        key=by_new, reverse=True)[:1000]
    fav_list = sorted(ids, key=by_hot, reverse=True)[:10000]

    out_data = {
        'generated_at': now.strftime('%Y-%m-%dT%H:%M:%SZ'),
        'count': len(merged),
        'videos': merged,
        'lists': {'hot': hot_list, 'new': new_list,
                  'month': month_list, 'fav': fav_list},
        'fav_ranked_by': prev_meta.get('fav_ranked_by', 'views'),
        'filtered': 'all-domestic',
        'source_generated_at': prev_meta.get('source_generated_at', ''),
        'fetched_91porn': len(found),
        'matched_play_url': n_matched,
    }
    with open(OUT, 'w', encoding='utf-8') as fh:
        json.dump(out_data, fh, ensure_ascii=False, separators=(',', ':'))
    print('wrote:', OUT, os.path.getsize(OUT), 'bytes', flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
