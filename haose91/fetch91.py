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
MIRROR = os.environ.get('HAOSE91_MIRROR', os.path.join(HERE, 'mirror_merged.json') if os.path.exists(os.path.join(HERE, 'mirror_merged.json')) else os.path.join(HERE, '..', 'haose', 'data.json'))
PREV = os.environ.get('HAOSE91_PREV', os.path.join(HERE, 'data.json'))
OUT = os.environ.get('HAOSE91_OUT', os.path.join(HERE, 'data.json'))

CATS = ['hd', 'hot', 'long', 'longer', 'md', 'mf', 'ori', 'rf', 'tf', 'top']
SEARCH_TERMS = ["户外", "身体", "位骑", "瑜伽", "诱人", "股肥", "职可", "猛男", "达人", "没想", "拿下", "拍摄", "公鸡", "好爽", "草莓", "生学", "猛干", "的很", "的美", "一视", "校花", "太骚", "乳女", "小女", "他妈", "想到", "公司", "下面", "回家", "体育", "大三", "被黑", "已婚", "大的", "骚女", "淫语", "忍不", "不行", "她家", "进去", "狗被", "骚妈", "风骚", "伺候", "踩踏", "一样", "生妹", "这大", "生可", "合集", "最新", "桃臀", "的极", "吞精", "打电", "品女", "菊花", "的好", "羞辱", "识的", "样的", "嫩穴", "品美", "北京", "妈的", "知道", "操她", "大像", "像传", "家里", "大肉", "屁眼", "开发", "大哥", "想要", "输出", "我操", "饥渴", "女生", "车震", "不错", "精彩", "操起", "分钟", "女仆", "翘臀", "什么", "跟鞋", "双飞", "尤物", "淫妻", "的时", "没有", "州大", "今天", "爱的", "的老", "中文", "操了", "的人", "出差", "纹身", "女老", "丝足", "男朋", "时候", "蜜桃", "美乳", "骚的", "模特", "的鸡", "美少", "啊啊", "臀熟", "服务", "约了", "美腿", "粉丝", "工作", "护士", "性欲", "嫂子", "的一", "小妹", "感觉", "舞蹈", "操我", "学姐", "制服", "贱狗", "舔脚", "内衣", "色情", "骚了", "射精", "气质", "肛门", "按摩", "露出", "淫水", "丝高", "口活", "情侣", "良家", "让我", "别人", "网红", "沙发", "差婊", "看简", "的母", "你的", "一直", "中出", "的少", "系列", "真是", "操到", "穿上", "岁大", "情人", "有完", "这个", "认识", "不停", "被大", "展示", "报已", "抽搐", "大长", "非常", "产自", "体验", "暴力", "成都", "受不", "萝莉", "内裤", "老板", "特别", "嘴里", "着老", "闺蜜", "小便", "白嫩", "流出", "玩弄", "叫声", "看着", "可以", "小少", "日常", "她的", "直播", "股熟", "男人", "友的", "还是", "太爽", "电话", "表情", "榨精", "外围", "怎么", "特写", "女孩", "骚妻", "粉嫩", "被我", "一下", "女同", "顶级", "满足", "颜射", "呻吟", "勾引", "的性", "超级", "小骚", "在家", "夫妻", "嫩妹", "床上", "不住", "骚话", "兄弟", "来了", "给我", "这样", "猛操", "享受", "一边", "传媒", "已更", "拍视", "激情", "无码", "不要", "传至", "至电", "健身", "完美", "广州", "原味", "不断", "女阿", "已上", "主动", "全程", "探花", "两个", "少女", "版已", "背着", "不了", "操逼", "白浆", "上传", "报群", "白虎", "国产", "小哥", "姿势", "出轨", "对白", "大屌", "兼职", "骚穴", "射了", "小穴", "哥哥", "女王", "深喉", "可爱", "漂亮", "女人", "更新", "第二", "各种", "同事", "穿着", "女主", "爽了", "插入", "最后", "视角", "妹妹", "狠狠", "骚母", "疯狂", "骑乘", "丰满", "深圳", "真实", "精液", "喷水", "鸡吧", "性爱", "可约", "老师", "舒服", "一起", "小姐", "白丝", "肉丝", "吃鸡", "的骚", "诱惑", "套内", "这么", "眼镜", "绿帽", "主人", "口爆", "直接", "人的", "操的", "伪娘", "肉棒", "淫荡", "了一", "炮友", "清纯", "长腿", "朋友", "的小", "出来", "御姐", "打桩", "情趣", "被操", "真的", "一次", "就是", "我的", "起来", "黑人", "妹子", "杭州", "刺激", "男友", "的大", "高颜", "啪啪", "学妹", "约炮", "做爱", "高跟", "性感", "抽插", "女上", "黑丝", "调教", "屁股", "女友", "熟女", "鸡巴", "无套", "老婆", "学生", "高潮", "老公", "巨乳", "反差", "身材", "大屁", "女大", "偷情", "完整", "肥臀", "大奶", "露脸", "骚逼", "口交", "丝袜", "大学", "整版", "足交", "第一", "颜值", "视频", "姐姐", "女神", "自拍", "骚货", "一个", "喜欢", "美女", "单男", "大鸡", "爆操", "阿姨", "酒店", "自慰", "上位", "电报", "的女", "自己", "奶子", "小母", "大学生", "大鸡巴", "高颜值", "套内射", "无套内", "骚母狗", "第一次", "小姐姐", "女上位", "女大学", "电报群", "整版已", "熟女阿", "女阿姨", "已上传", "版已上", "至电报", "上传至", "传至电", "拍视频", "屁股熟", "股熟女", "小少妇", "了一个", "自拍视", "太爽了", "电报已", "国产自", "产自拍", "报已更", "受不了", "已更新", "有完整", "反差婊", "大长腿", "的少妇", "岁大屁", "的母狗", "大奶子", "着老公", "丝高跟", "臀熟女", "女同事", "男朋友", "高跟鞋", "操起来", "大像传", "像传媒", "极品美", "认识的", "极品女", "大鸡吧", "大肉棒", "丝足交", "打电话", "背着老", "蜜桃臀", "的时候", "忍不住", "第一视", "原创", "母狗", "少妇", "后入", "人妻", "内射", "极品", "偷拍", "空姐", "主播", "野战", "乳交", "群交", "乱伦", "母子", "父女", "JK", "COS", "潮吹"]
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
