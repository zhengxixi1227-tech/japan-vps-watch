# hstv — official 91porn.com mirror (GitHub Pages)

Live: https://zhengxixi1227-tech.github.io/japan-vps-watch/hstv/

Static mirror of the OFFICIAL 91porn.com. No login, no ads, no VIP UI,
no VPN needed (github.io opens direct on Telecom; the video files are
direct mp4s from the official CDN).

## How it works

- `fetch.py` (stdlib-only Python) runs in GitHub Actions every 30 min
  (`.github/workflows/hstv-refresh.yml`), fetches the official lists
  (`v.php?category=hot|top|mf|md|ori…`, plus `index.php` for 今日热门）,
  then each video's page (using the `c=` token from the list link —
  without it the video page is Cloudflare-403), and writes
  `data/videos.json` (title, duration, views, favorites, date, poster,
  direct mp4 URL).
- The mp4 URL is recovered from the video page's `strencode2("...")`
  call (it is just `unescape()` of a `<source src="...mp4?...">` tag).
  Signed URLs expire ~2h, so entries younger than 90 min are reused.
- Frontend (`index.html` / `app.js` / `style.css`) is a static SPA that
  reads `data/videos.json`: search, sorts (最新/最热/本月最热/收藏最多）,
  hot tags, 今日热门， video pages with a custom progress bar (buffered
  portion shown, drag-to-seek, bright high-contrast colors), portrait
  fill fix, background/resume, and a download button (direct mp4 file).

## Official-site limits (guest fetcher)

- Videos newer than 7 days have NO player for guests (official rule:
  "New videos are for logged-in members only... Guests can watch videos
  older than 7 days"). They are still listed with full metadata and
  become playable automatically once they age past 7 days.
- Author names are hidden from guests ("Login to view"); only the
  author's profile UID is stored (for grouping). No author name is
  invented.
- Download on the official site is a VIP feature in its UI, but the
  mp4 file itself is served to any guest viewer of an eligible video,
  so the mirror links it directly.
- RSS feeds are 404 on the official site; the `f.php` links are app
  downloads, not data. Live (webcam.php) redirects (302) for guests
  and is not included.

## Files

- `fetch.py` — official fetcher (91porn.com)
- `fetch_plus.py` — kept for the separate 好色TV (91porn.plus) mirror,
  built by another agent in `/haose/`; NOT used here
- `index.html`, `app.js`, `style.css` — static frontend
- `data/videos.json` — generated data (do not hand-edit)
