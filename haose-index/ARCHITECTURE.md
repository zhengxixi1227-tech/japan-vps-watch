# haose 全量目录架构 — 服务器端索引 + 手机端分页

> 定稿 2026-12-05。用户已确认（"做吧"）：56 万全部抓到服务器上做目录，手机一页一页翻、搜索，点开才播。
> 约束：只存元数据（不存视频文件、不预取 m3u8）；手机一次只拿一页（约 20 条）；国产 only；慢抓走 GitHub Actions；试看站 haose2/ 先验证，live haose/、hstv/ 在验证通过前不动。

## 1. 现状（实测过的事实）

- 源站 91porn.plus，目录总量约 56 万视频。live haose 的 data.json 目前只攒了 43,351 条（lists.json，2026-12-05 04:06 UTC）——不是全量。
- 源站端点（haose/scrape.py 在 Actions runner 上已跑通，VM 直连被拦、浏览器直读被拒，**所有源站访问只走 Actions runner 或 Cloudflare edge**）：
  - 列表：`GET /videos?page=N&type=hot|new`，JSON-LD ItemList，每页 24 条（id/标题/缩略图/日期）。深页 OFFSET 很慢，1000 页爬取曾超时；只爬前 20 页，深度靠作者扩展。
  - 搜索：`GET /search?keywords=Q&page=N`，JSON-LD 搜索列表，每页 24 条。早先实测：最热 23,471 页（×24 ≈ 56 万）、作者"自拍偷拍" 389 页、"熟女"搜索 1,053 页。
  - 作者：`GET /search?keywords=user_<作者>&page=N`，每页 24 条，偏移小，可爬完单个作者全集。
  - 视频页：`GET /video/<id>?server=hd1`，JSON-LD 含 `contentUrl`（tm.losers.app 签名 m3u8，约 2 小时有效）、作者、时长、观看数、标签。页面约 1.1MB SSR HTML。
  - 速率（runner 实测）：20 并发约 12–20 页/秒，15 分钟跑约 4,000 次视频页抓取，未见封禁。
- 播放链路已验证：haose-proxy（`https://haose-proxy.pages.dev/`）转发 tm.* 流并修正 Content-Type（m3u8 → `application/vnd.apple.mpegurl`，.ts → `video/MP2T`）；haose2 播放器已修（preload auto、延迟缩略图、playsinline、每会话只自动全屏一次、拖动时不换线路），commit eafbaabf。
- live haose/index.html 仍一次加载整个 data.json（11MB），iPhone 上"正在加载…"转圈；data-0..3.json + lists.json + progress.json 是之前被否决的分片重写留下的残留，页面没在用。

## 2. 架构：三层

```
源站 91porn.plus
   │  (a) Actions runner 慢抓：只取元数据        (b) Worker 实时查：列表/搜索/取流
   ▼                                              ▼
haose-idx/ 静态索引文件 (Pages 上)        haose-proxy Worker /api/*
   │  元数据分片 + 倒排 + 排序数组                │  查索引 → 一页 20 条
   ▼                                              ▼
手机 haose2/live.html：搜索框 + 列表分页（页码/跳页）+ 点开播
```

### 2.1 元数据索引 haose-idx/（服务器端，静态文件）

- **条目**（每视频一条，约 150 字节，不存 m3u8，不存缩略图 URL——缩略图可由 id 拼出 `https://tp.losers.app/<id>.jpg`）：
  `[id, 标题, 作者, 时长, 观看数, 日期, 标签]`，另配一个稳定整型序号 seq（发现顺序）。
- **元数据分片** `haose-idx/meta/<NNNN>.json`：每片 5,000 条，约 0.8MB；56 万 → 112 片，约 90MB。按 seq 取片：`片号 = seq // 5000`。
- **id → seq** `haose-idx/idmap/<首字符>.json`：`{id: seq}`，约 62 个文件，共约 14MB。深链 `#/v/<id>` 靠它定位。
- **倒排（搜索用）** `haose-idx/gram/<首字十六进制>.json`：标题+作者+标签切成二字 gram（中文）+ 整词（作者名、标签、拉丁词），每 gram 一条倒排表，表内 seq 按观看数倒序，增量编码（delta + varint + base64，见 §2.3）。约 1,700 万条 posting，编码后约 30–45MB，分到约 3,000 个首字文件（10KB–2MB/个）。
- **排序数组** `haose-idx/order/date.json`、`views.json`：全量 seq 按日期 / 观看数倒序，同样增量编码，各约 1.1MB。列表浏览（最新/最热）直接切片，不用再排。
- **清单** `haose-idx/meta.json`：`{count, next_seq, generated_at, shards}`，手机/Worker 先读它就知道索引覆盖量。
- **总量估算**：元数据 90MB + 倒排 30–45MB + idmap 14MB + 排序 2MB ≈ **140–150MB 静态文件**，约 3,200 个文件。放 GitHub 同仓库（单文件 <100MB 限制内；每轮增量推送 1–2MB）。若仓库过重，后续再迁到独立 Pages 项目（API 直传，不走 git）。

### 2.2 查询路径（手机一次只拿一页，约 20 条）

| 需求 | 路径 | 说明 |
|---|---|---|
| 最新/最热翻页 | Worker 读 `order/date.json` 或 `views.json`，切 20 个 seq → 读对应 meta 片 → 返回一页 | 不碰源站，深页也不慢 |
| 跳页 | 同上，`page=N` 直接算偏移 | 页码总数 = `ceil(count/20)`，约 28,000 页 |
| 搜索关键词 | Worker：分词 → 取最稀有 gram 的桶文件 → 与其他 gram 求交 → 取前 24（已按观看数排好）→ 读 meta 片补标题 | 全量 56 万内搜；桶文件缺失（索引未建到）时回退到实时源站搜索 |
| 搜作者 | 作者精确桶 `author/<hash>.json`（索引内）或实时 `/search?keywords=user_<作者>` | 同上 |
| 实时列表/搜索（索引未覆盖时） | Worker 现取源站 `/videos` 或 `/search` 页，服务端解析 JSON-LD、国产过滤，返回 24 条 | 覆盖全量 56 万，是索引建成前的保底；深页可能慢，Worker 10 秒超时即报错不硬等 |
| 点开播 | Worker `GET /api/stream?id=<id>`：现取视频页 → 取 `contentUrl` → 返回经 haose-proxy 的 m3u8 地址 → 播放器播 | 每次点开现取，2 小时过期问题不存在 |

- **国产过滤**（全链路同一套规则，haose/scrape.py 移植到 JS）：假名/片假名、AV 番号形（字母+数字）、关键词（日本/日系/女优/东京/大阪/骑兵/步兵…）、已知日本女优名单、欧美关键词与人名、作者含"欧美"/假名。过滤在源站页解析后、返回前做；一页滤后不足 20 条时 Worker 自动多取一页源站页补足（最多 3 页）。

### 2.3 编码（省体积，Worker/前端共用）

- 倒排表与排序数组统一存为：`{"n": 总数, "b64": "<delta-varint-base64>"}`。
  - 步骤：首值原样 varint，之后每值存与前值的差（zigzag 编码，因排序数组是倒序、差可为负）；varint 每字节 7bit、最高位为续位；整体 base64。
  - 倒排表按 seq 升序存，Worker 取交集后在候选集上按观看数排前 24（候选通常 <5,000，读 meta 片排序可接受）。
- JS 解码约 30 行（index.py 与 Worker/demo 共用同一实现，先在 haose2 试看批上验证）。

## 3. 慢抓计划（GitHub Actions，Muse 之外跑）

- **新 workflow `haose-index-build.yml`**（已备好文件，见 haose-index/workflow.yml；因 gh 无 workflow 权限，需由主代理经网页端放入 `.github/workflows/` 后启用）：
  - 触发：定时每 30 分钟（GitHub 实际约每小时跑一次）+ 手动触发；并发组 `haose-index`，超时 30 分钟。
  - 每轮只做：`python3 haose-index/index.py`——读本仓库 checkout 里的 `haose/data.json`（现有的 haose-mirror workflow 每小时仍在攒它），把新增视频并入 `haose-idx/`（新 seq、meta 片、gram 桶、排序数组、idmap、progress.json），提交 `haose-idx/` 有改动的文件。
  - 不在索引 workflow 里再跑 scrape.py（避免两个 workflow 抢 data.json）；data.json 的增长仍由 haose-mirror 负责。
- **增长来源**：haose/scrape.py 现有机制（列表前 20 页 + 作者轮换扩展 80 作者/轮 + 旧视频补取）继续攒 data.json；index.py 只做"搬运工"（data.json → haose-idx/）。
- **两道坎（已预见）**：
  1. `haose/scrape.py` 的 `MAX_VIDEOS = 150,000` 上限：data.json 到 15 万会丢最旧的纯索引条目。索引本身不受影响（已入库的不会丢），但 data.json 之后的新发现速度会受限。到 15 万之前需做 **Phase B**：把 scrape.py 改成直接读写 `haose-idx/` 分片（不再经 data.json 单文件），另立任务、另行验证。
  2. 速率实测未知：目前 data.json 43,351 条；按 runner 每轮约 2,000 次视频页抓取、每小时约 1 轮计，理论新视频入库约 1–2 万/天，**56 万全量约 3–5 周**（含 Phase B）。以实际跑出的轮次数据为准，不拍脑袋报数。
- **断点续跑**：`haose-idx/progress.json` 存 `next_seq`、`indexed_ids` 计数、`last_data_generated_at`；index.py 按 id 去重，重复跑不重复入库；任一轮失败不影响已入库。

## 4. 试看先行（haose2/，已做 / 待做）

- **已做**：`haose2/idx/` 试看批——188 条（hot.json 全量，国产已滤）建成 meta 片 + gram 桶 + 排序数组 + idmap，证明编码与文件结构可用。
- **待做**（子任务，已派发）：haose-proxy Worker 加 `/api/list`、`/api/search`、`/api/author`、`/api/stream`、`/api/idx-search`；`haose2/live.html` 演示页（搜索框 + 列表分页 + 点开播，复用已修播放器）；部署后小米 CDP 验证：搜索出结果、翻页、跳页、新视频点开播，报实测耗时。
- **通过标准**：小米上搜索 1 次出结果、连续翻 3 页不断、跳页 1 次到位、新视频点开 20 秒内出声出画面且播 30 秒不卡；国产过滤抽查 20 条 0 漏网。
- **live haose/、hstv/ 在此之前不动。**
