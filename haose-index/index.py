#!/usr/bin/env python3
"""haose metadata index builder: haose/data.json -> haose-idx/ sharded index.

Runs on the GitHub Actions runner (NOT on the VM: the runner is the one
that can reach the source and that holds the repo checkout).
One workflow step per run: read data.json (grown by haose/scrape.py),
merge every not-yet-indexed video into the permanent index, write back
only the files that changed, commit haose-idx/.

What is stored (metadata ONLY -- no video files, no m3u8):
  meta/<NNNN>.json   5,000 videos per shard: [id, title, author, dur,
                     views, date, tags, ts]  (thumb is derived from id:
                     https://tp.losers.app/<id>.jpg, so it is not stored)
  idmap/<c>.json     {id: seq} sharded by first char of id (deep links)
  gram/<hex>.json    inverted index: {gram: "<delta-varint-base64>"} --
                     gram = CJK bigram or whole token (author/tag/latin
                     word); bucket file per FIRST CHARACTER of the gram
                     (hex of its code point). Posting lists are seqs
                     in ASCENDING seq order (delta-encoded).
  order/date.json    all seqs by date desc (then views desc)
  order/views.json   all seqs by views desc
  meta.json          {count, next_seq, generated_at}
  progress.json      {next_seq, indexed, last_data_generated_at}

Encoding (shared with the Worker / demo JS, see codec.js):
  seq lists -> deltas -> unsigned varint bytes (7 bits/byte, high bit
  = continuation) -> base64. First value stored as itself.

Domestic-only: same rules as haose/scrape.py (imported when available,
embedded fallback otherwise). A non-domestic video is never indexed.

Idempotent + resumable: progress.json tracks next_seq and the
data.json generation time already merged; re-running adds only new ids
and updates entries whose ts grew (meta in place; new grams merged in,
stale grams never removed -- acceptable, ranking unaffected).

Usage (runner):
  python3 haose-index/index.py [--data haose/data.json] [--out haose-idx]
Usage (local trial batch, e.g. from haose2/hot.json):
  python3 haose-index/index.py --data haose2/hot.json --out haose2/idx \
      --layout single
Stdlib only.
"""
import base64
import json
import os
import re
import sys
from datetime import datetime, timezone

SHARD_SIZE = 5000

# ---------------------------------------------------------------- codec
def varint_encode(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _zz(n):
    return (n << 1) if n >= 0 else ((-n << 1) - 1)


def _unzz(u):
    return (u >> 1) if (u & 1) == 0 else -((u >> 1) + 1)


def encode_seq_list(seqs):
    """Seqs in ANY order -> base64(varints). First value raw; the rest
    are zigzag-encoded deltas (order arrays are date/views DESC, so
    deltas can be negative -- plain varint would loop forever)."""
    if not seqs:
        return ""
    buf = bytearray()
    buf += varint_encode(seqs[0])
    prev = seqs[0]
    for s in seqs[1:]:
        buf += varint_encode(_zz(s - prev))
        prev = s
    return base64.b64encode(bytes(buf)).decode("ascii")


def decode_seq_list(b64):
    """Inverse of encode_seq_list (kept here for tests; JS port in codec.js)."""
    if not b64:
        return []
    raw = base64.b64decode(b64)
    vals, shift, cur = [], 0, 0
    for byte in raw:
        cur |= (byte & 0x7F) << shift
        if byte & 0x80:
            shift += 7
        else:
            vals.append(cur)
            cur, shift = 0, 0
    out, prev = [], 0
    for i, u in enumerate(vals):
        prev = u if i == 0 else prev + _unzz(u)
        out.append(prev)
    return out


# ------------------------------------------------------- domestic filter
try:
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                    "..", "haose"))
    from scrape import is_japanese, is_western, is_bad_author  # noqa
    HAVE_SCRAPE = True
except Exception:
    HAVE_SCRAPE = False

    def is_japanese(title):
        t = title or ""
        if re.search(r"[\u3040-\u309F\u30A0-\u30FF]", t):
            return True
        if re.search(r"[A-Za-z]{2,}[-\s]?\d{3,}", t):
            return True
        if re.search(r"日本|日系|女优|日本AV|东京|大阪|名古屋|AV女优|骑兵|步兵", t):
            return True
        return False

    def is_western(title):
        return bool(re.search(r"欧美|梅兰妮|梦露|Monroe|Riley Reid|"
                              r"Mia Khalifa|Lisa Ann|Brandi Love|"
                              r"Angela White|Abella Danger|Stoya|"
                              r"Tori Black", title or ""))

    def is_bad_author(author):
        a = author or ""
        return ("欧美" in a or
                bool(re.search(r"[\u3040-\u309F\u30A0-\u30FF]", a)))


# ------------------------------------------------------------- tokenize
_CJK = re.compile(r"[\u4e00-\u9fff\u3400-\u4dbf]")
_SPLIT = re.compile(r"[^\w\u4e00-\u9fff\u3400-\u4dbf]+", re.UNICODE)


def tokenize(title, author, tags):
    """Grams for the inverted index: CJK bigrams + whole tokens."""
    grams = set()
    for text in [title or "", author or ""] + list(tags or []):
        for seg in _SPLIT.split(text):
            if not seg:
                continue
            if len(seg) >= 2:
                grams.add(seg.lower() if seg.isascii() else seg)
            # CJK bigrams inside the segment
            chars = list(seg)
            for i in range(len(chars) - 1):
                if _CJK.match(chars[i]) and _CJK.match(chars[i + 1]):
                    grams.add(chars[i] + chars[i + 1])
    return grams


def gram_bucket(gram):
    return "%04x" % ord(gram[0])


# ---------------------------------------------------------------- index
class Index:
    def __init__(self, out_dir, layout="sharded"):
        self.out = out_dir
        self.layout = layout
        self.meta = {}          # seq -> [id, t, a, d, v, dt, tg, ts]
        self.id2seq = {}        # id -> seq
        self.next_seq = 0
        self.grams = {}         # gram -> set(seq)
        self.dirty_meta = set()  # shard numbers to rewrite
        self.dirty_gram = set()  # bucket names to rewrite
        self.dirty_idmap = set()
        self.load()

    # -- paths
    def meta_path(self, seq):
        if self.layout == "single":
            return os.path.join(self.out, "meta-0.json")
        return os.path.join(self.out, "meta",
                            "%04d.json" % (seq // SHARD_SIZE))

    def gram_path(self, gram):
        if self.layout == "single":
            return os.path.join(self.out, "gram.json")
        return os.path.join(self.out, "gram", gram_bucket(gram) + ".json")

    def idmap_path(self, vid):
        if self.layout == "single":
            return os.path.join(self.out, "idmap.json")
        return os.path.join(self.out, "idmap", vid[0].lower() + ".json")

    # -- load existing state
    def load(self):
        prog = os.path.join(self.out, "progress.json")
        if os.path.exists(prog):
            try:
                p = json.load(open(prog, encoding="utf-8"))
                self.next_seq = int(p.get("next_seq", 0))
            except Exception:
                pass
        mfile = os.path.join(self.out, "meta.json")
        if not os.path.exists(mfile):
            return
        # meta shards
        mdir = os.path.join(self.out, "meta")
        shards = []
        if os.path.isdir(mdir):
            shards = [os.path.join(mdir, f) for f in os.listdir(mdir)
                      if f.endswith(".json")]
        single = os.path.join(self.out, "meta-0.json")
        if os.path.exists(single):
            shards.append(single)
        for path in sorted(shards):
            try:
                d = json.load(open(path, encoding="utf-8"))
            except Exception:
                continue
            start = int(d.get("start", 0))
            for i, entry in enumerate(d.get("videos", [])):
                seq = start + i
                self.meta[seq] = entry
                self.id2seq[entry[0]] = seq
                if seq >= self.next_seq:
                    self.next_seq = seq + 1
        # gram buckets (only loaded lazily per bucket on merge; full load
        # for the small single layout)
        if self.layout == "single":
            gfile = os.path.join(self.out, "gram.json")
            if os.path.exists(gfile):
                try:
                    d = json.load(open(gfile, encoding="utf-8"))
                    for g, b64 in d.items():
                        self.grams[g] = set(decode_seq_list(b64))
                except Exception:
                    pass

    def load_gram_bucket(self, bucket):
        if self.layout == "single":
            return
        path = os.path.join(self.out, "gram", bucket + ".json")
        if not os.path.exists(path):
            return
        try:
            d = json.load(open(path, encoding="utf-8"))
        except Exception:
            return
        for g, b64 in d.items():
            if g not in self.grams:
                self.grams[g] = set(decode_seq_list(b64))

    # -- merge
    def add_or_update(self, vid, v):
        """Returns 'new', 'updated' or 'skip'."""
        if is_japanese(v.get("t", "")) or is_western(v.get("t", "")):
            return "skip"
        if is_bad_author(v.get("a", "")):
            return "skip"
        ts = int(v.get("ts", 0) or 0)
        entry = [vid, v.get("t", ""), v.get("a", ""), v.get("d", ""),
                 int(v.get("v", 0) or 0), v.get("dt", ""),
                 list(v.get("tg", []) or []), ts]
        grams = tokenize(entry[1], entry[2], entry[6])
        if vid in self.id2seq:
            seq = self.id2seq[vid]
            old = self.meta.get(seq)
            if old and int(old[7]) >= ts and old[1] == entry[1]:
                return "skip"
            self.meta[seq] = entry
            self.dirty_meta.add(seq // SHARD_SIZE if self.layout != "single"
                                else 0)
            self._merge_grams(grams, seq)
            return "updated"
        seq = self.next_seq
        self.next_seq += 1
        self.meta[seq] = entry
        self.id2seq[vid] = seq
        self.dirty_meta.add(seq // SHARD_SIZE if self.layout != "single"
                            else 0)
        self.dirty_idmap.add(vid[0].lower())
        self._merge_grams(grams, seq)
        return "new"

    def _merge_grams(self, grams, seq):
        for g in grams:
            bucket = gram_bucket(g)
            if g not in self.grams:
                self.load_gram_bucket(bucket)
                self.grams.setdefault(g, set())
            if seq not in self.grams[g]:
                self.grams[g].add(seq)
                self.dirty_gram.add(bucket)

    # -- write
    def write(self, generated_at):
        os.makedirs(self.out, exist_ok=True)
        # meta shards
        shards = {}
        for seq, entry in self.meta.items():
            key = seq // SHARD_SIZE if self.layout != "single" else 0
            shards.setdefault(key, []).append((seq, entry))
        for key, items in shards.items():
            items.sort()
            if self.layout == "single":
                path = os.path.join(self.out, "meta-0.json")
                start = 0
            else:
                os.makedirs(os.path.join(self.out, "meta"), exist_ok=True)
                path = os.path.join(self.out, "meta",
                                    "%04d.json" % key)
                start = key * SHARD_SIZE
            data = {"start": start,
                    "videos": [e for _, e in items]}
            self._write_json(path, data)
        # gram buckets
        if self.layout == "single":
            data = {g: encode_seq_list(sorted(s))
                    for g, s in sorted(self.grams.items()) if s}
            self._write_json(os.path.join(self.out, "gram.json"), data)
        else:
            by_bucket = {}
            for g, s in self.grams.items():
                by_bucket.setdefault(gram_bucket(g), {})[g] = \
                    encode_seq_list(sorted(s))
            os.makedirs(os.path.join(self.out, "gram"), exist_ok=True)
            for bucket, data in by_bucket.items():
                self._write_json(os.path.join(self.out, "gram",
                                              bucket + ".json"), data)
        # idmap
        if self.layout == "single":
            self._write_json(os.path.join(self.out, "idmap.json"),
                             dict(self.id2seq))
        else:
            by_char = {}
            for vid, seq in self.id2seq.items():
                by_char.setdefault(vid[0].lower(), {})[vid] = seq
            os.makedirs(os.path.join(self.out, "idmap"), exist_ok=True)
            for c, data in by_char.items():
                self._write_json(os.path.join(self.out, "idmap",
                                              c + ".json"), data)
        # order arrays (rebuilt each run: cheap, one sort each)
        by_date = sorted(self.meta,
                         key=lambda s: (self.meta[s][5], self.meta[s][4]),
                         reverse=True)
        by_views = sorted(self.meta, key=lambda s: self.meta[s][4],
                          reverse=True)
        self._write_json(os.path.join(self.out, "order.json"), {
            "date": encode_seq_list(by_date),
            "views": encode_seq_list(by_views),
            "n": len(self.meta),
        })
        # manifests
        self._write_json(os.path.join(self.out, "meta.json"), {
            "count": len(self.meta),
            "next_seq": self.next_seq,
            "generated_at": generated_at,
        })
        self._write_json(os.path.join(self.out, "progress.json"), {
            "next_seq": self.next_seq,
            "indexed": len(self.meta),
            "updated_at": generated_at,
        })

    @staticmethod
    def _write_json(path, data):
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, path)


def main():
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=None)
    ap.add_argument("--out", default=None)
    ap.add_argument("--layout", choices=["single", "sharded"],
                    default="sharded")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    here = os.path.dirname(os.path.abspath(__file__))
    root = os.path.dirname(here)
    data_path = args.data or os.path.join(root, "haose", "data.json")
    out_dir = args.out or os.path.join(root, "haose-idx")
    with open(data_path, encoding="utf-8") as f:
        data = json.load(f)
    videos = data.get("videos", {})
    print("source: %s (%d videos, generated %s)"
          % (data_path, len(videos), data.get("generated_at")))
    idx = Index(out_dir, layout=args.layout)
    print("loaded index: %d entries, next_seq=%d"
          % (len(idx.meta), idx.next_seq))
    counts = {"new": 0, "updated": 0, "skip": 0}
    items = sorted(videos.items(),
                   key=lambda kv: (kv[1].get("dt", ""), kv[0]), reverse=True)
    if args.limit:
        items = items[:args.limit]
    for vid, v in items:
        counts[idx.add_or_update(vid, v)] += 1
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    idx.write(now)
    print("merge: %s; index now %d entries"
          % (counts, len(idx.meta)))
    # self-check: decode one gram bucket and one order array
    if idx.grams:
        g0 = sorted(idx.grams)[0]
        back = decode_seq_list(encode_seq_list(sorted(idx.grams[g0])))
        assert back == sorted(idx.grams[g0]), "codec round-trip failed"
        print("codec self-check ok (gram %r: %d postings)"
              % (g0, len(idx.grams[g0])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
