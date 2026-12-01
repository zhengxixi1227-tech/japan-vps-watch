# free-vps-watch（免费搭节点扫描）

每 2 小时扫描公开来源，找新的免费 VPS/主机搭节点。跑在 GitHub Actions 里
（仓库 zhengxixi1227-tech/japan-vps-watch，工作流 free-vps-scan.yml，每 2 小时），
不烧 Muse 额度；只有出现**预检通过**的新候选时 FREE_VPS_LEADS.md 才会变，
轻量 hook `free-vps-leads` 每 30 分钟看一眼文件哈希，变了才叫醒 Muse。

## 来源（Wang 2026-12-01 定：推特为主）

1. **X/推特帖子（主）**：DuckDuckGo 搜 site:x.com + FxTwitter 读帖，只看 14 天内的；6 组关键词。
2. **GitHub 仓库（备选）**：推特扫不到时，去仓库里找免费 VPS 部署项目/清单（Search API，30 天内更新的）。
3. 论坛：LowEndTalk 新帖 RSS、NodeSeek、LINUX DO 最新帖（机房 IP 被拦时记为 unreachable，不致命）。
4. 盯着的官网：vpsfree.io（免费档名额计数）、skeet.cc.cd（恢复/挂掉）。

**不扫电报**（Wang 2026-12-01：扫起来费劲，要加群，时效性不好确定）。

## 规则（Wang 2026-12-01 立规）

- 免费搭节点：不要绑卡、不要手机号验证、不要实名/护照/KYC，能在大陆激活
- 能跑节点：有 root/SSH，或能跑长期进程的面板；PaaS、没 SSH、自动休眠、8 小时上限的不算
- 按评论区判断：评论说明确不能搭节点 = 真不能；官方写“严禁搭节点，发现封号” = 技术上能搭（免责条款）
- 亚洲（香港/新加坡/日本/韩国/台湾）优先，其他地区也报（排后）
- 免费的封了也不心疼

## 预检（Altare 教训，2026-12-01）

每个纸面候选都要先过官网预检才进线索文件：
1. 官网能打开；2. 官网确实有免费套餐；3. 首页没有硬门槛
   （要绑卡 / 要手机号验证 / 要实名护照 / 要绑 Discord / 要学生认证）。
地区、配置、续期从官网文字里提取（能提就提）。
**预检不过的只记在 free_vps_state.json 的 pending 里，不进线索文件，不提醒。**

注意：vyce、natbox、hax、altare 的名额状态登录后才看得到，官网首页看不出来，
所以不盯它们的首页 —— 首页没写“满了”不等于有空位（vyce 首页就是纯广告，
免费池其实是满的）。

## 怎么看结果

- **`FREE_VPS_LEADS.md`** — 预检通过的新候选。只有出现新候选时才会更新；文件变化 = 有新线索。
- **`free_vps_state.json`** — 每次扫描的状态：每个源是否可达、看了多少帖子、已见过的帖子 ID、预检不过的原因、盯着的官网状态。

## 已知线索（不重复报）

VPSFree.io（注册中）、vyce（满额）、Nodaroo、natbox（掉落）、Leaf's VPS（2 天）、
UlziX（无名额）、Hax（登不进）、Altare（明早重试）、Tamago（群里等活动）、
Alwaysdata（太慢）、skeet（挂着）。见 FREE_VPS_LEADS.md 底部。
