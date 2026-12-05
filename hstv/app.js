/* hstv official mirror — static frontend for 91porn.com data.
   Data: data/videos-0.json + data/videos-1.json (sharded, 100k videos
   each; the full ~172k-video archive is deep-crawled by GitHub
   Actions every 5 min, mp4 URLs refreshed hourly by the URL-refresh
   job). Falls back to the legacy data/videos.json if the shards are
   not there yet. No login, no ads, no VIP UI. One direct mp4 line per
   video (the official site's guest stream). Author names are hidden
   from guests on the official site, so rows show title + duration +
   views + favorites + date. Videos newer than 7 days have no stream
   for guests (official rule) — they are listed with a "新视频" mark
   and become playable automatically once they age past 7 days.
   Chinese-title-only (Wang 2026-12-05): only videos whose title
   contains a Chinese character are shown; pure-English titles are
   hidden (the fetcher also never stores them). */
(function () {
  "use strict";
  var PAGE_SIZE = 24;
  var TAGS = ["熟女", "少妇", "人妻", "学生", "绿帽", "内射", "巨乳", "露脸", "高颜值", "自慰", "阿姨", "偷情", "高潮", "换妻", "丝袜", "口爆", "体育生", "单男"];
  var SORTS = { new: "最新", hot: "最热", month: "本月最热", faved: "收藏最多" };
  var DATA = null;
  var main = document.getElementById("main");

  function esc(s) {
    return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
  }
  function fmtViews(n) {
    n = parseInt(n || "0", 10);
    if (!n) return "";
    if (n >= 1000) return (n / 1000).toFixed(1) + "k";
    return String(n);
  }
  function fmtNum(n) {
    n = parseInt(n || "0", 10);
    return n ? String(n) : "";
  }
  // Chinese-title-only (Wang 2026-12-05): show only videos whose title
  // contains at least one Chinese character. Safety net — the fetcher
  // already drops non-Chinese titles before storing, but an old shard
  // can still carry a few.
  var CJK_RE = /[\u3400-\u4dbf\u4e00-\u9fff]/;
  function hasChinese(t) {
    return !!t && CJK_RE.test(t);
  }
  function params() {
    return new URLSearchParams(location.search);
  }
  function go(url) {
    history.pushState(null, "", url);
    render();
    window.scrollTo(0, 0);
  }
  function link(p) {
    return "?" + p;
  }

  function rowHtml(v) {
    var meta = [];
    if (v.dur) meta.push(esc(v.dur));
    if (v.views) meta.push("<b>" + fmtViews(v.views) + "次观看</b>");
    if (v.favs) meta.push("<b>" + fmtNum(v.favs) + "收藏</b>");
    if (v.date) meta.push(esc(v.date));
    if (v.author) meta.push('<span class="author">' + esc(v.author) + "</span>");
    var badge = v.playable ? "" : '<span class="badge">新视频·暂无播放</span>';
    var thumb = v.thumb
      ? '<a class="thumb" href="' + link("v=" + encodeURIComponent(v.id)) + '"><img src="' + esc(v.thumb) + '" loading="lazy" alt="" onerror="this.parentNode.style.display=\'none\'"><span class="dur">' + esc(v.dur || "") + "</span></a>"
      : "";
    return '<div class="row">' + thumb +
      '<div class="txt"><a href="' + link("v=" + encodeURIComponent(v.id)) + '"><h3>' + esc(v.title) + badge + "</h3></a>" +
      '<p class="meta">' + meta.join(" · ") + "</p></div></div>";
  }

  function pagerHtml(page, totalPages, base) {
    var prev = page > 1
      ? '<a href="' + link(base + "page=" + (page - 1)) + '">← 上一页</a>'
      : '<span class="dis">← 上一页</span>';
    var next = (page < totalPages)
      ? '<a href="' + link(base + "page=" + (page + 1)) + '">下一页 →</a>'
      : '<span class="dis">下一页 →</span>';
    var jump = '<form class="jump" id="jumpForm"><span class="pg">第 ' + page + " 页 / 共 " + totalPages + ' 页</span>' +
      '<input type="number" name="page" min="1" max="' + totalPages + '" value="' + page + '" inputmode="numeric">' +
      '<button type="submit">跳页</button></form>';
    return '<div class="pager">' + prev + jump + next + "</div>";
  }

  function listView(sort, page, q) {
    var list = [];
    if (q) {
      var keys = q.toLowerCase().split(/\s+/).filter(Boolean);
      list = Object.values(DATA.videos).filter(function (v) {
        if (!hasChinese(v.title)) return false;
        var t = (v.title || "").toLowerCase();
        var a = (v.author || "").toLowerCase();
        return keys.every(function (k) { return t.indexOf(k) >= 0 || a.indexOf(k) >= 0; });
      });
      // search results: newest first
      list.sort(function (a, b) { return (b.date || "").localeCompare(a.date || ""); });
    } else {
      var ids = (DATA.lists[sort] || DATA.lists.hot || []);
      list = ids.map(function (id) { return DATA.videos[id]; }).filter(function (v) { return v && hasChinese(v.title); });
    }
    var totalPages = Math.max(1, Math.ceil(list.length / PAGE_SIZE));
    if (page > totalPages) page = totalPages;
    var slice = list.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);
    var base = q ? "q=" + encodeURIComponent(q) + "&" : "sort=" + sort + "&";

    var tabs = "";
    if (!q) {
      tabs = '<div class="tabs">' + Object.keys(SORTS).map(function (k) {
        return '<a class="' + (k === sort ? "on" : "") + '" href="' + link("sort=" + k) + '">' + SORTS[k] + "</a>";
      }).join("") + "</div>";
    }
    var tags = '<div class="tags">' + TAGS.map(function (t) {
      return '<a href="' + link("q=" + encodeURIComponent(t)) + '">' + esc(t) + "</a>";
    }).join("") + "</div>";

    var today = "";
    if (!q && sort === "new" && page === 1) {
      var tIds = (DATA.lists.today || []).slice(0, 8);
      var tVs = tIds.map(function (id) { return DATA.videos[id]; }).filter(function (v) { return v && hasChinese(v.title); });
      if (tVs.length) {
        today = '<div class="sect"><span>●</span> 今日热门</div><div class="rows">' +
          tVs.map(rowHtml).join("") + "</div>";
      }
    }
    var title = q ? "搜索：" + q : SORTS[sort] || "最新";
    var body = tabs + tags + today +
      (slice.length ? '<div class="rows">' + slice.map(rowHtml).join("") + "</div>"
        : '<p class="err">' + (page > 1 ? "到底了，没有更多视频了，点上一页回去。" : "没有找到视频，换个词试试。") + "</p>") +
      pagerHtml(page, totalPages, base);
    main.innerHTML = body;
    document.title = title + " - 91资源全集";
    bindNav(sort, q);
    bindJump(base);
    bindLinks();
  }

  function playerView(id) {
    var v = DATA.videos[id];
    if (!v || !hasChinese(v.title)) {
      main.innerHTML = '<p class="err">这个视频不在当前数据里，可能是刚下架或还没收录。回首页再看看。</p><p><a class="back" href="?home=1">← 回首页</a></p>';
      document.title = "打不开 - 91资源全集";
      bindLinks();
      return;
    }
    var meta = [];
    if (v.dur) meta.push(esc(v.dur));
    if (v.views) meta.push(fmtViews(v.views) + "次观看");
    if (v.favs) meta.push(fmtNum(v.favs) + "收藏");
    if (v.comments) meta.push(fmtNum(v.comments) + "评论");
    if (v.date) meta.push("发布：" + esc(v.date));
    if (v.author) meta.push("作者：" + esc(v.author));
    var head = '<p><a class="back" href="javascript:history.back()">← 返回</a></p>' +
      "<h1>" + esc(v.title) + "</h1>" +
      '<p class="meta">' + meta.join(" · ") + "</p>";
    if (!v.playable || !v.mp4) {
      main.innerHTML = head +
        '<p class="warn">这个视频暂时没有播放地址，可能是刚发布或已下架，稍后再看（数据每5分钟更新一次，播放地址每小时刷新）。</p>' +
        (v.thumb ? '<p><img src="' + esc(v.thumb) + '" style="width:100%;border-radius:8px" alt=""></p>' : "") +
        relatedHtml(v);
      document.title = v.title + " - 91资源全集";
      bindLinks();
      return;
    }
    main.innerHTML = head +
      '<div class="vwrap"><video id="pv" src="' + esc(v.mp4) + '" controls preload="metadata" poster="' + esc(v.thumb || "") + '" crossorigin="anonymous" playsinline webkit-playsinline oncontextmenu="return false"></video><div id="spd">2倍速</div></div>' +
      '<div class="seek" id="seek"><div class="bar" id="seekBar"><div class="buf" id="seekBuf" style="width:0%"></div><div class="played" id="seekPlayed" style="width:0%"></div><div class="thumb" id="seekThumb" style="left:0%"></div></div><div class="times"><span id="seekCur">00:00</span><span class="total" id="seekTot">' + esc(v.dur || "") + "</span></div></div>" +
      '<p><a class="dlbtn" href="' + esc(v.mp4) + '" download>⬇ 下载视频</a></p>' +
      '<p class="dlnote">直接下载官方视频文件（mp4）。iPhone 上点下载后选“存储到文件”即可保存；也可以长按链接选“下载链接文件”。</p>' +
      relatedHtml(v);
    document.title = v.title + " - 91资源全集";
    bindLinks();
    setupPlayer(v);
  }

  function relatedHtml(v) {
    var mine = (DATA.lists[v.id] || []);
    var pool = [];
    var seen = {};
    seen[v.id] = 1;
    Object.values(DATA.lists).forEach(function (ids) {
      if (ids.indexOf(v.id) >= 0) {
        ids.forEach(function (id) {
          if (!seen[id] && DATA.videos[id]) { seen[id] = 1; pool.push(DATA.videos[id]); }
        });
      }
    });
    // same author first
    var sameAuthor = Object.values(DATA.videos).filter(function (x) {
      return hasChinese(x.title) && v.author_uid && x.author_uid === v.author_uid && x.id !== v.id;
    });
    var rel = sameAuthor.concat(pool.filter(function (x) {
      return hasChinese(x.title) && sameAuthor.indexOf(x) < 0;
    })).slice(0, 12);
    if (!rel.length) return "";
    return '<div class="sect" style="margin-top:20px">相关推荐</div><div class="rows">' +
      rel.map(rowHtml).join("") + "</div>";
  }

  function setupPlayer(v) {
    var video = document.getElementById("pv");
    var spd = document.getElementById("spd");
    var fsDone = false;
    video.addEventListener("play", function () {
      if (fsDone) return;
      fsDone = true;
      if (document.fullscreenElement || document.webkitFullscreenElement) return;
      if (video.requestFullscreen) { video.requestFullscreen().catch(function () {}); }
      else if (video.webkitEnterFullscreen) { try { video.webkitEnterFullscreen(); } catch (e) {} }
    });
    var lpTimer = null, lpOn = false;
    function lpStart() {
      if (lpOn) return;
      lpTimer = setTimeout(function () { lpOn = true; video.playbackRate = 2; spd.style.display = "block"; }, 400);
    }
    function lpEnd(e) {
      if (lpTimer) { clearTimeout(lpTimer); lpTimer = null; }
      if (lpOn) { lpOn = false; video.playbackRate = 1; spd.style.display = "none"; if (e) e.preventDefault(); }
    }
    video.addEventListener("touchstart", lpStart, { passive: true });
    video.addEventListener("touchend", lpEnd);
    video.addEventListener("touchcancel", lpEnd);
    video.addEventListener("mousedown", lpStart);
    video.addEventListener("mouseup", lpEnd);
    video.addEventListener("mouseleave", lpEnd);
    video.addEventListener("contextmenu", function (e) { e.preventDefault(); });

    // ---- custom seek bar: buffered + played + drag-to-seek ----
    var bar = document.getElementById("seekBar");
    var bufEl = document.getElementById("seekBuf");
    var playedEl = document.getElementById("seekPlayed");
    var thumbEl = document.getElementById("seekThumb");
    var curEl = document.getElementById("seekCur");
    var totEl = document.getElementById("seekTot");
    function fmtT(s) {
      s = Math.max(0, Math.floor(s || 0));
      var h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), ss = s % 60;
      var mm = (h ? String(h).padStart(2, "0") + ":" : "") + String(m).padStart(2, "0") + ":" + String(ss).padStart(2, "0");
      return mm;
    }
    function paint() {
      var d = video.duration || 0;
      if (!d) return;
      var pct = (video.currentTime / d) * 100;
      playedEl.style.width = pct + "%";
      thumbEl.style.left = pct + "%";
      curEl.textContent = fmtT(video.currentTime);
      totEl.textContent = fmtT(d);
      // buffered: show the furthest buffered end as a light band
      var end = 0;
      try {
        for (var i = 0; i < video.buffered.length; i++) {
          if (video.buffered.end(i) > end) end = video.buffered.end(i);
        }
      } catch (e) {}
      bufEl.style.width = Math.min(100, (end / d) * 100) + "%";
    }
    video.addEventListener("timeupdate", paint);
    video.addEventListener("progress", paint);
    video.addEventListener("loadedmetadata", paint);
    setInterval(function () { if (!video.paused && !video.ended) paint(); }, 500);
    var scrubbing = false;
    function seekFromEvent(e) {
      var r = bar.getBoundingClientRect();
      var x = (e.clientX - r.left) / r.width;
      x = Math.max(0, Math.min(1, x));
      var d = video.duration || 0;
      if (d) video.currentTime = x * d;
      paint();
    }
    bar.addEventListener("pointerdown", function (e) {
      scrubbing = true;
      try { bar.setPointerCapture(e.pointerId); } catch (err) {}
      seekFromEvent(e);
      e.preventDefault();
    });
    bar.addEventListener("pointermove", function (e) { if (scrubbing) seekFromEvent(e); });
    bar.addEventListener("pointerup", function () { scrubbing = false; });
    bar.addEventListener("pointercancel", function () { scrubbing = false; });

    // ---- portrait fit: sample the frame, crop baked-in black bars ----
    var barCanvas = document.createElement("canvas");
    function contentIsNarrow() {
      try {
        var w = 72, h = 40;
        barCanvas.width = w; barCanvas.height = h;
        var ctx = barCanvas.getContext("2d");
        ctx.drawImage(video, 0, 0, w, h);
        var d = ctx.getImageData(0, 0, w, h).data;
        var midY = Math.floor(h / 2);
        var isDark = function (x, y) { var i = (y * w + x) * 4; return d[i] < 24 && d[i + 1] < 24 && d[i + 2] < 24; };
        var left = 0; while (left < w && isDark(left, midY)) left++;
        var right = w - 1; while (right >= 0 && isDark(right, midY)) right--;
        return (right - left + 1) < w * 0.62;
      } catch (e) { return false; }
    }
    function fitVideo() {
      if (!video.videoWidth || !video.videoHeight) return;
      var isPortrait = video.videoHeight > video.videoWidth || contentIsNarrow();
      if (isPortrait) video.classList.add("portrait");
      else video.classList.remove("portrait");
    }
    video.addEventListener("loadedmetadata", fitVideo);
    fitVideo();
    var lastFit = 0;
    video.addEventListener("timeupdate", function () {
      var now = Date.now();
      if (now - lastFit < 2000) return;
      lastFit = now;
      if (!video.paused && video.readyState >= 2) fitVideo();
    });

    // ---- background/resume: reload fresh and continue where it stopped ----
    var wasPlayingBeforeHide = false;
    function onShow() {
      if (!wasPlayingBeforeHide) return;
      wasPlayingBeforeHide = false;
      var t = video.currentTime || 0;
      video.load();
      video.addEventListener("loadedmetadata", function h() {
        video.removeEventListener("loadedmetadata", h);
        if (t > 1) { try { video.currentTime = t; } catch (e) {} }
        video.play().catch(function () {});
      });
    }
    document.addEventListener("visibilitychange", function () {
      if (document.hidden) { wasPlayingBeforeHide = !video.paused && !video.ended; }
      else { onShow(); }
    });
    window.addEventListener("pageshow", function () { onShow(); });

    // ---- stall / error recovery: reload the same signed mp4, resume ----
    var reloads = 0;
    function reloadFrom(t, wasPlaying) {
      if (reloads >= 10) return;
      reloads++;
      video.src = v.mp4 + (v.mp4.indexOf("?") >= 0 ? "&" : "?") + "r=" + Date.now();
      video.load();
      video.addEventListener("loadedmetadata", function h() {
        video.removeEventListener("loadedmetadata", h);
        if (t > 1) { try { video.currentTime = t; } catch (e) {} }
        if (wasPlaying) video.play().catch(function () {});
      });
    }
    video.addEventListener("error", function () {
      var c = video.error && video.error.code;
      if (c === 2 || c === 3 || c === 4) reloadFrom(video.currentTime || 0, !video.paused);
    });
    var stallLastT = -1, stallSince = 0;
    setInterval(function () {
      if (video.paused || video.ended) { stallLastT = video.currentTime; stallSince = Date.now(); return; }
      if (video.currentTime !== stallLastT) { stallLastT = video.currentTime; stallSince = Date.now(); return; }
      if (Date.now() - stallSince > 6000) { stallSince = Date.now(); reloadFrom(video.currentTime || 0, true); }
    }, 2000);
  }

  function bindNav(sort, q) {
    var home = document.getElementById("navHome");
    var all = document.getElementById("navAll");
    if (home) home.className = (!q && sort === "new") ? "on" : "";
    if (all) all.className = (!q && sort !== "new") ? "on" : "";
    var si = document.getElementById("searchInput");
    if (si) si.value = q || "";
  }
  function bindJump(base) {
    var f = document.getElementById("jumpForm");
    if (!f) return;
    f.addEventListener("submit", function (e) {
      e.preventDefault();
      var p = Math.max(1, parseInt(f.page.value || "1", 10) || 1);
      go("?" + base + "page=" + p);
    });
  }
  function bindLinks() {
    main.querySelectorAll('a[href^="?"]').forEach(function (a) {
      a.addEventListener("click", function (e) {
        e.preventDefault();
        go(a.getAttribute("href"));
      });
    });
    var foot = document.createElement("p");
    foot.className = "foot";
    foot.textContent = "数据更新于 " + (DATA.updated || "") + " · 来源 91porn.com 官方 · 每5分钟更新，播放地址每小时刷新 · 无登录 无广告";
    main.appendChild(foot);
  }

  function render() {
    if (!DATA) return;
    var p = params();
    try {
      if (p.get("home") === "1") { try { localStorage.removeItem("hstv_last"); } catch (e) {} }
      else if (p.get("v") || p.get("q") || p.get("page") || p.get("sort")) {
        try { localStorage.setItem("hstv_last", location.href); } catch (e) {}
      } else {
        var last = null;
        try { last = localStorage.getItem("hstv_last"); } catch (e) {}
        if (last && last !== location.href) { history.replaceState(null, "", last); }
      }
    } catch (e) {}
    p = params();
    var v = p.get("v");
    if (v) { playerView(v); return; }
    var q = p.get("q") || "";
    var sort = p.get("sort") || "new";
    if (!SORTS[sort]) sort = "new";
    var page = Math.max(1, parseInt(p.get("page") || "1", 10) || 1);
    listView(sort, page, q);
  }

  document.getElementById("searchForm").addEventListener("submit", function (e) {
    e.preventDefault();
    var q = document.getElementById("searchInput").value.trim();
    if (q) go("?q=" + encodeURIComponent(q));
    else go("?sort=new");
  });
  window.addEventListener("popstate", render);
  // Data lives in 2 shards (videos-0.json + videos-1.json, 100k videos
  // each). Fetch both, merge the videos dicts, take lists from shard 0.
  // A missing shard is treated as empty; if neither shard exists yet,
  // fall back to the legacy single data/videos.json (pre-migration).
  function loadShard(url) {
    return fetch(url, { cache: "no-store" })
      .then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
      .catch(function () { return null; });
  }
  Promise.all([loadShard("data/videos-0.json"), loadShard("data/videos-1.json")])
    .then(function (shards) {
      var s0 = shards[0], s1 = shards[1];
      if (!s0 && !s1) {
        return loadShard("data/videos.json").then(function (d) {
          if (!d) throw new Error("no data");
          return d;
        });
      }
      var videos = {};
      var lists = (s0 && s0.lists) || {};
      var updated = "";
      [s0, s1].forEach(function (s) {
        if (!s) return;
        if (s.videos) {
          Object.keys(s.videos).forEach(function (id) { videos[id] = s.videos[id]; });
        }
        if (s.updated && (!updated || s.updated > updated)) updated = s.updated;
      });
      return { updated: updated, source: (s0 && s0.source) || "https://91porn.com", lists: lists, videos: videos };
    })
    .then(function (d) { DATA = d; render(); })
    .catch(function () {
      main.innerHTML = '<p class="err">视频数据还没生成，请稍后再刷新。数据每5分钟自动更新一次。</p>';
    });
})();
