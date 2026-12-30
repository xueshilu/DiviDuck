# DiviDuck — A股核心红利资产实时监控与分红承诺核验看板

在线实时访问（GitHub Pages）：<https://xueshilu.github.io/DiviDuck/>  
代码仓库：<https://github.com/xueshilu/DiviDuck>

这是一个零依赖、可同时运行于 **GitHub Pages（任意设备实时直连访问）** 与 **本机 Python 桌面服务** 的 A 股红利监控看板。

## 当前跟踪标的（11 只）

| 代码 | 名称 | 行业 |
| --- | --- | --- |
| `601398.SH` | 工商银行 | 银行 |
| `600600.SH` | 青岛啤酒 | 食品饮料 |
| `601899.SH` | 紫金矿业 | 有色金属 |
| `600452.SH` | 涪陵电力 | 公用事业 |
| `600938.SH` | 中国海油 | 石油石化 |
| `000895.SZ` | 双汇发展 | 食品饮料 |
| `000933.SZ` | 神火股份 | 有色金属 |
| `600887.SH` | 伊利股份 | 食品饮料 |
| `601318.SH` | 中国平安 | 非银金融 |
| `001286.SZ` | 陕西能源 | 公用事业 |
| `600916.SH` | 中国黄金 | 黄金珠宝 |

## 核心功能

- **顶部全局按股票筛选**：支持单选、多选及「仅看持仓」模式，一键联动筛选 KPI 概览、持仓预估、派息公告动态、卡片/对比表、近 3 年分红明细及分红承诺来源。
- **持仓股数持久化与 2026 / 2027 分红预估**：持仓数据持久化存储在仓库配置文件 [`data/portfolio.json`](data/portfolio.json) 中，所有设备打开看板即可自动加载；支持在卡片内或「批量编辑持仓」中修改（本机模式自动落盘并支持一键 `git push`，GitHub Pages 模式支持通过本机可选 PAT 一键提交或复制 JSON 跳转 GitHub 网页编辑），同时提供 3 档 2027 预测模型（基线延续 / 近3年均值 / 稳健+5%，自动纳入伊利股份 `≥1.22 元/股` 等年度承诺保底）、个股自定义 2027 每股派息及红利税口径切换。
- **近 3 年归母净利润（按年 / 按季度切换）**：在「实时股价与分红概览」的卡片视图与排行对比表中，展示近 3 年归母净利润与同比增速（数据源自东方财富业绩报表 `RPT_LICO_FN_CPD`）；支持一键切换 **净利按年**（近 3 个完整年报 + 最新累计报告期）与 **净利按季度**（近 12 个单季趋势柱图，自动识别负利润并列出最近 4 个单季明细与滚动 TTM）。
- **实时股价与动态股息率（TTM，手动刷新）**：打开页面时加载最新行情，后续可通过「立即刷新股价」手动更新；盘前/未开盘时自动以昨收价（`prev_close`）作为参考价显示并计算股息率。
- **近 3 年全部分红明细**：覆盖近 3 年滚动窗口的实施分配记录，支持按个股、除权/报告年份、仅看已实施筛选；已对紫金矿业 2026 中期预披露及双汇发展 2026 中期不分配做口径去重校正。
- **分红承诺金额、分红率与官方公告来源核验**：逐条展示承诺底线、2025 实际分红率、核心条款摘要及可点击的东方财富公告原文链接。
- **非股价更新发现引擎**：自动检测新增分红方案、除权登记日变更及最新分红/回报规划/章程公告。
- **响应式布局**：桌面端保持多列看板视图，手机与平板浏览器自动切换为单列舒适排版。

## 运行模式

### 1. GitHub Pages 实时直连模式（推荐，任何设备可访问）

打开托管后的 GitHub Pages 链接即可在电脑、手机、平板上实时访问，**无需自建后端或暴露任何 API Key**：

- 页面加载时立即渲染内置基线快照，随后通过 HTTPS 探测：非本机服务环境自动进入 **Pages 实时直连模式**。
- **实时股价（手动刷新）**：打开页面时及手动点击「立即刷新股价」时，浏览器直接请求 **东方财富 Push2（HTTPS + JSONP 兜底）**，异常时自动降级至 **腾讯财经（`qt.gtimg.cn`）**。
- **分红与公告巡检（每 5 分钟 / 手动点击）**：先拉取最新的 `./data/snapshot_fallback.json`（吸收 GitHub Actions 同步结果），再直连东方财富分红数据库与公告接口进行差量比对，已读/未读状态保存在当前浏览器的 `localStorage` 中。
- **GitHub Actions 定时同步**：[`.github/workflows/pages.yml`](.github/workflows/pages.yml) 在每个交易日北京时间 `08:50`、`12:00`、`15:20`、`20:30` 自动运行 `python3 server.py --snapshot`，刷新基线快照并部署到 GitHub Pages。

### 2. 本机 Python 桌面服务模式（支持同花顺金融数据 API 主源）

```bash
# 可选：在 config.local.json 中配置 fuyao_api_key（已加入 .gitignore，绝不会提交）
./start.sh
# 然后访问 http://127.0.0.1:8785
```

本机模式下页面会自动识别 `/api/health` 并优先使用同花顺金融数据 API（`fuyao.aicubes.cn`），异常时自动降级至东方财富 / 腾讯财经。

## 启用 GitHub Pages 与可选 Secret

1. 将本仓库推送到 GitHub（GitHub Free 账号使用 GitHub Pages 需设为 **Public**）。
2. 进入仓库 **Settings → Pages → Build and deployment → Source**，选择 **GitHub Actions**。
3. 确认 **Settings → Actions → General → Workflow permissions** 已允许 **Read and write permissions**（用于定时任务自动提交最新快照）。
4. （可选）如需 GitHub Actions 定时刷新基线快照时也优先走同花顺金融数据 API，可在 **Settings → Secrets and variables → Actions** 中新增 Repository secret：`FUYAO_API_KEY`。未配置时 Actions 会自动使用东方财富 / 腾讯财经数据源，不影响发布。
5. 可在 **Actions** 标签页手动触发 `Refresh Snapshot & Deploy GitHub Pages` 进行首次部署。

## 维护与增删标的

1. 编辑 `server.py` 中的 `STOCKS` 列表。
2. 在 `data/commitments.json` 中补充对应标的的分红承诺与官方公告来源。
3. 运行 `python3 server.py --snapshot` 刷新 `data/snapshot_fallback.json` 和 `index.html` 内置快照。
4. 提交并推送至 `main` 分支，GitHub Actions 会自动重新构建并发布 GitHub Pages。

## 安全说明

- `config.local.json`、`data/monitor_state.json` 和 `_site/` 已列入 `.gitignore`。
- GitHub Actions 仅打包公开静态文件（`index.html`、`data/snapshot_fallback.json`、`data/commitments.json`、`data/portfolio.json`、`.nojekyll`），并内置密钥泄露检查步骤。
- 注意：`data/portfolio.json` 随仓库公开（以便多设备打开即加载），请勿在其中填入任何密码或 Token。若在 GitHub Pages 页面使用「一键提交到 GitHub」功能，所填 GitHub Token 仅保存于当前浏览器 `localStorage`，绝不会写入仓库。
- **切勿**将 `sk-fuyao-` 等 API Key 写入任何已跟踪文件或前端代码。
