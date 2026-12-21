# Full-site index evaluation (2026-12-22)
Goal: any keyword search complete, not per-keyword crawls.

## Measured basis
- shunu index: 20,342 items, index.json 6.6MB => ~325 bytes/card.
- Source search cap: 10,000 / 417 pages per big keyword.
- Slow budget: <=100 pages/run, >=2.5s/request, external Actions only.

## Plan
1. Phase A (running): 4 keywords round-robin
   shunu/feishu/tanke/shufu, slices + author expansion.
2. Phase B discovery: category lists (latest/hot/hd/nonpaid/long)
   paginated slowly to collect cards + new authors not seen yet.
   Category pagination cap must be probed first (may also cap 417).
3. Phase C global author queue: every discovered author, full list,
   keep ALL titles (no keyword filter), dedupe by video id.
   New authors found during C append to queue. This is the only
   route past the search cap to low-view old videos.
4. Storage: shard by year (index-YYYY.json) + authors.json;
   do not ship one giant JSON. 100k videos ~= 33MB raw,
   300k ~= 100MB raw; gzip/shard fetch in worker, cache at edge.
   Git repo is staging only; publish shards to Pages/R2-style static.
5. Search: worker loads relevant shards, title substring match,
   date-desc, paginate 24/page; playback original jiuse chain,
   转码中 badge kept, no VPN, test site first.
6. Incremental: daily latest-list head crawl for new videos;
   author queue only for newly seen authors.

## Unknowns / risks
- Total site video/author count unknown until discovery runs;
  time estimate = author_pages_total / 100 pages-per-run.
  If authors average 5 pages and there are 5k authors:
  25k pages = 250 runs. At ~12 runs/day effective: ~3 weeks.
  Bigger author universe scales linearly; report real numbers
  after Phase B instead of promising a date.
- Category lists may cap like search; author route still works
  for discovered authors, undiscovered authors are the gap.
- Deleted/private videos unreachable. Dates may be ingest dates.
