// haose-idx codec — JS port of haose-index/index.py's seq-list encoding.
// Posting lists / order arrays are stored as {"n": N, "b64": "..."} or as
// plain base64 strings: deltas of ascending seqs -> unsigned varints
// (7 bits/byte, high bit = continuation) -> base64.
// Also: the same tokenize() as index.py, so queries hit the same grams.

// base64 -> bytes (works in browser + Workers; no Buffer needed)
function b64ToBytes(b64) {
  if (!b64) return new Uint8Array(0);
  var bin = atob(b64);
  var out = new Uint8Array(bin.length);
  for (var i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

// base64 delta-varint -> seq array (any order: first value raw,
// the rest are zigzag-encoded deltas -- order arrays are DESC).
function decodeSeqList(b64) {
  var raw = b64ToBytes(b64);
  var vals = [], cur = 0, shift = 0;
  for (var i = 0; i < raw.length; i++) {
    var byte = raw[i];
    cur |= (byte & 0x7f) << shift;
    if (byte & 0x80) { shift += 7; }
    else { vals.push(cur); cur = 0; shift = 0; }
  }
  var out = [], prev = 0;
  for (var j = 0; j < vals.length; j++) {
    var u = vals[j];
    if (j === 0) { prev = u; }
    else { prev += (u & 1) === 0 ? (u >> 1) : -((u >> 1) + 1); }
    out.push(prev);
  }
  return out;
}

function isCJK(ch) {
  var c = ch.charCodeAt(0);
  return (c >= 0x4e00 && c <= 0x9fff) || (c >= 0x3400 && c <= 0x4dbf);
}

// Same grams as index.py tokenize(): CJK bigrams + whole tokens.
function tokenizeQuery(q) {
  var grams = {};
  var parts = (q || "").split(/[^\w\u4e00-\u9fff\u3400-\u4dbf]+/u);
  for (var p = 0; p < parts.length; p++) {
    var seg = parts[p];
    if (!seg) continue;
    if (seg.length >= 2) grams[seg.toLowerCase()] = 1;
    for (var i = 0; i < seg.length - 1; i++) {
      if (isCJK(seg[i]) && isCJK(seg[i + 1])) grams[seg[i] + seg[i + 1]] = 1;
    }
  }
  return Object.keys(grams);
}

// Intersection of sorted seq arrays (posting lists).
function intersectLists(lists) {
  if (!lists.length) return [];
  lists.sort(function (a, b) { return a.length - b.length; });
  var set = {};
  for (var i = 0; i < lists[0].length; i++) set[lists[0][i]] = 1;
  for (var j = 1; j < lists.length; j++) {
    var next = {};
    for (var k = 0; k < lists[j].length; k++) {
      if (set[lists[j][k]]) next[lists[j][k]] = 1;
    }
    set = next;
    if (!Object.keys(set).length) break;
  }
  return Object.keys(set).map(Number).sort(function (a, b) { return a - b; });
}

if (typeof module !== "undefined") {
  module.exports = { decodeSeqList: decodeSeqList, tokenizeQuery: tokenizeQuery, intersectLists: intersectLists };
}
