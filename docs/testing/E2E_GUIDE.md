# 🧪 TG-Media-Hub 端到端验证与验收指南 (E2E Testing Guide)

本文档面向测试工程师、系统实施人员与开源贡献者，是 TG-Media-Hub 的**统一端到端（E2E）质量保证全景指南**。它兼顾了基于真实账号的**实机人工快速冒烟**与覆盖系统深度重构的**分场景验收清单**。

---

## 0. 测试体系全景 (Four-Tier Testing System)

为避免低效冗长的人工回归，系统自 2026-10 起全面采用**四层 E2E 治理体系**。下面按执行环境列出各层职责：

```mermaid
graph TD
    subgraph CI["自动化门禁 (CI Gate)"]
        R["Tier R: 退役/单元集成测试<br/>• pytest & vitest 覆盖<br/>• 阻断 CI，提交即跑"]
    end

    subgraph Auto["专职 E2E 自动化套件 (手动触发)"]
        A["Tier A: Agent-UI / Playwright<br/>• tests/e2e_ui/ 异步驱动<br/>• E2E_UI=1 触发，页面与交互断言"]
        L["Tier L: 真链路 Live Harness<br/>• tests/e2e_live/ 真实网络<br/>• E2E_LIVE=1 触发，三通道对账"]
    end

    subgraph Manual["实机人工层 (按需/发版前)"]
        H["Tier H: 主观感官体验<br/>• 三端秒开、切点音画同步、转码听感<br/>• 生产/实机环境可用性快速冒烟"]
    end
```

- **R 层（自动化退役）**：纯业务逻辑、参数校验与接口契约，已固化在常规 `tests/` 单元测试中，由 CI 自动门控。
- **L 层（Live 真链路）**：涉及真实的 Telegram MTProto 交互与 PikPak 远端网络，由 `tests/e2e_live/` 在受控环境触发。
- **A 层（UI 自动化）**：前端视图路由、响应式状态与表单保持，由 `tests/e2e_ui/`（Playwright）执行。
- **H 层（人工感官残留）**：涉及播放器首帧延迟、切点音画同步与主观听感，保留人工实机抽检。

---

## 1. 快速实机冒烟与感官验收 (Manual Sanity & Sensory)

面向部署完成或大版本发版前的实机人工验收，耗时约 15~30 分钟。

### 1.1 环境与前置准备
| 角色 | 状态要求 | 业务职责 |
| :--- | :--- | :--- |
| **主 Userbot** | 已登录且正常就绪（建议同时具备普通号与 Premium 号） | 发送占位卡、执行原地 edit 回填、超限大文件切片传输 |
| **Bot Pool** | 轮询池中有 $\ge 2$ 个有效 Bot | 小文件正式媒体并发轮流发送 |
| **测试频道** | 私密测试频道（如 `E2E-Test`） | Userbot 必须具备管理员发帖权限，Bots 需具备发帖权限 |
| **PikPak 账号**| 状态为 `VALID` 且有可用容量 | 云端免落盘流式发布与归档 |

### 1.2 4 大核心业务流验收
1. **场景 1：失败可感知（⏳ Photo 占位卡生成）**
   - **操作**：提交 2 个视频的发布任务；在第 2 个文件上传中人为中断网络 10 秒后恢复。
   - **断言**：频道内生成 16:9 标准暗底占位海报卡，附带失败原因；任务中心标记为 `⏳ 占位待回填`；集数序号不中断。
2. **场景 2：原地编辑自愈（✅ Edit 回填与无序重修）**
   - **操作**：在控制台找到上述失败任务，点击「重试」。
   - **断言**：频道原占位卡被 Telegram Edit API 原地更新为正式视频，**原消息 ID 保持不变**；频道底部无孤儿消息。
3. **场景 3：PikPak 免落盘零磁盘流式发布**
   - **操作**：在 PikPak 工作台选择远程文件夹，选择结构化归档并提交发布；监控宿主机。
   - **断言**：宿主机 `/app/downloads` 零临时文件暴涨；内存增量按通道分别受控（PikPak 单发/`raw`/VSSE 及PikPak fMP4 新分卷按所配 `PIKPAK_RING_BUFFER_MB`（默认 `50 MiB`）及各自预读/队列缓冲核算，fMP4 另计独立有界上传队列（默认 12 块 = `6 MiB`，最高并发 64 块 = `32 MiB`）、`part_0_buffer`、`pending_chunk`、在途分块、`fragments_meta`、小文件模式最多 `10 MiB` 的暂存缓冲及 FFmpeg 子进程内存核算，详见 [STREAMING_AND_SPLITTING.md](../architecture/STREAMING_AND_SPLITTING.md)）；发布后远端网盘文件移动至归档目录并保留层级。
4. **场景 4：超限大文件流式切片发布**
   - **操作**：准备超过 Telegram 单文件限制（普通号 `2000 MiB (1.95 GiB)` / Premium `4000 MiB (3.91 GiB)`）的大文件提交流式发布。
   - **断言**：自动切分且各分卷以原生视频卡片形态呈现（非裸二进制文件）；分卷标题规范标注序号与总数。

### 1.3 H 层主观感官体验检查
- **H-01 分卷三端即点即播与首帧流畅度**：在 Telegram Desktop、iOS 与 Android 客户端点击超限分卷视频，验证起播时间 < 3s，进度条可任意拖动不卡死。
- **H-02 分卷切点音画同步逐帧观感**：以 0.5x 慢速播放分卷衔接处（Part 1 尾部与 Part 2 头部），肉眼和耳朵确认画面无停滞、音画严格对齐。
- **H-03 fMP4 转码后音质听感**：针对非 AAC 音轨源（如 AC3/E-AC3）经 FFmpeg 管道转码的分卷产物进行试听，确认无破音、底噪或声道丢失。
- **H-04 冷启动引导链（默认 Userbot 准入）**：以全新空数据目录冷启动服务，确认浏览器首屏为部署者引导屏；分别以 QR 扫码与 OTP 验证码双通道各完成一次默认账号绑定（含开启两步验证密码的账号），准入后控制台全链路可用；引导中断重启后二维码保持；错误引导密钥被明确拒绝。
- **H-05 公网控制台锁定矩阵**：公网入口无 `API_KEY` 时业务页面呈现锁定屏且 WebSocket 断开（1008）；配置 `API_KEY` 并携带凭证后全链路放通；`CONSOLE_REQUIRE_API_KEY=false` 时本机回环直连保持免认证，`CONSOLE_REQUIRE_API_KEY=true` 时回环请求同样执行公网认证/锁定策略；回环反代漏转发头时按公网处理（锁定）；仅残留 `TG_API_KEY` 而未配置 `API_KEY` 时启动快速失败并提示改名，两者并存时启动放通并输出弃用告警。
- **H-06 移动端真机巡检**：真手机浏览器（视口 ≤768px）巡检任务中心移动卡片流、批量操作栏最后任务可达、创建流三 Tab、详情抽屉高度受控（约 88dvh）与刘海屏 safe-area。
- **H-07 封面与准入目检**：真 Telegram 客户端确认视频消息携带封面；全黑片源封面回退占位海报而非黑帧；透明图无白底伪影；存储页 `.m4v` 出现在媒体预览；发布提交前修改目标文件夹被门禁拦截。
- **H-08 断网恢复（LIVE-18）**：在隔离的测试实例和专用频道启动一条能观察到切片与发送阶段的分卷发布任务。分别在切片、发送阶段切断测试实例出网约 30 秒，恢复后等待该阶段重新推进再继续。记录任务 ID、断网与重连日志、进度恢复和最终成功状态。用只读客户端核对测试频道，每个预期分卷恰有一条成功消息。
- **Web 2FA 实机验收**：`scripts/accept_2fa.sh` 的发码模式在隔离实例和专用测试账号上运行。同一实例按客户端 IP 保存待验证挑战，再次发码会更新该挑战。

---

## 2. 自动化 E2E 套件运行指引 (Automated Suites)

### 2.1 Playwright UI 自动化套件

离线 UI 使用 `E2E_UI_MOCKED=1 uv run pytest tests/e2e_ui/test_ui_mocked.py`。真实 UI 单独授权，使用独立测试配置、专用会话、空库和本机独占端口。参见 [UI 指南](../../tests/e2e_ui/README.md)。

### 2.2 #85 分卷验收

按 [单场景示例与清理协议](../../tests/e2e_live/README.md) 填写 tests/e2e_live/.env.offline。选 `recovery` 补块、`staging` 暂存、`volumes` 顺读或 `batch` 混合恢复。运行 `uv run python tests/e2e_live/acceptance.py --config tests/e2e_live/.env.offline --commit "$(git rev-parse HEAD)"`。每轮固定样本、发送身份、目标、字节、消息、时长与新证据目录，暂存和混合恢复要求两个不同频道。按 Ctrl+C 或在输出目录创建 STOP，保留部分结果。只用假数据演示正式产物与故障注入两类脱敏报告，分别记录干预、命中、回退、应用净荷、链路测量和验证读回。真实验收、播放与启用结论仍未验证。

#102–#105 每轮先确认测试账号、专用会话、权限、样本范围、独立频道、预检、停机窗口、预算、干预及清理对象。旧测试默认跳过，必须显式指定进程开关、`--e2e-config` 和获授权的具体节点。自启新建 scratch、关闭库内自动恢复并拒绝旧任务，attach 无法证明隔离而拒绝接入。先持久化本轮回执再清除任务。未决、迟到或有依赖时保留现场，按账本独立重试清理。KEEP_MSGS 仍会清理旧套件任务行。不得顺带运行归档、删除账号或自动恢复用例。

环境准备通过 [prep.py](../../tests/e2e_live/prep.py) 单独执行，默认只读、离线。详见 [准备步骤与授权边界](../../tests/e2e_live/README.md)。

Telegram 恢复（#102）已提供受控实测套件 `tests/e2e_live/test_telegram_recovery.py`（需显式 `E2E_LIVE=1`、`E2E_RECOVERY_APPROVED=1` 与 `--e2e-config`）、离线全栈回归 `tests/core/test_telegram_recovery_offline.py` 及可供 私有暂存 复用的目标频道与原件核对工具 `tests/e2e_live/harness/target_verify.py`。未注入源码服务、零延迟插桩对照和故障注入分开记录。整轮预算、停止文件、独立回执与异常保留见 [Telegram 恢复 验收说明](../../tests/e2e_live/README.md)。生产默认值维持关闭。

私有暂存（#103）已提供受控双频道实测套件 `tests/e2e_live/test_private_staging.py`（需显式 `E2E_LIVE=1`、`E2E_STAGING_APPROVED=1`、`--e2e-config` 及两个互异的私密广播频道 `E2E_LIVE_TARGET_CHAT` / `E2E_STAGE_CHANNEL`，可选 `E2E_STAGING_WAIT_TIERS_S` 控制真实等待档位）与离线全栈回归 `tests/core/test_private_staging_offline.py`。未注入源码对照与故障注入场景（C1–C11）分列记录两频道增量、残留、刷新、原件校验与独立回收；停用、显式配置与存量回收见 [部署指南](../guides/DEPLOYMENT.md) 与 [配置手册](../guides/CONFIGURATION.md)。生产默认保持 `PIKPAK_FMP4_STAGING=false`，私有位置始终由使用者显式指定。

动态分卷、提前收卷、连续顺读与播放质量（#104）已提供受控实测套件 `tests/e2e_live/test_volumes_acceptance.py`（需显式 `E2E_LIVE=1`、`E2E_VOLUMES_APPROVED=1` 与 `--e2e-config`）与离线全栈回归 `tests/core/test_volumes_acceptance_offline.py`。未注入源码服务对照（支持 `volumes.ts` 与 `volumes-audio.ts` 双样本）与故障注入矩阵（D1–D12）分列记录源读、代理服务字节、上传确认、早收命中、连续顺读、原件 `ffprobe`/`ffmpeg -xerror` 拖动及音轨覆盖，并与 H-01/H-02/H-03 实机客户端抽测互补。

混合批次综合故障演练、正式产物复验与逐项启用决策（#105）已提供受控实测套件 `tests/e2e_live/test_mixed_batch.py`（需显式 `E2E_LIVE=1`、`E2E_BATCH_APPROVED=1`、`--e2e-config` 与双独立私密频道，支持 `E2E_BATCH_ARTIFACT_MODE=nodev_source|docker|source`、`E2E_BATCH_SAMPLES` 与 `E2E_BATCH_VERIFY_DOWNLOADS=1`）及离线全栈回归 `tests/core/test_mixed_batch_offline.py`。经授权的 Track 2 综合演练（E1–E7 全部通过，0 重复消息、0 暂存残留、0 未决项）与 Track 1 `--no-dev` 纯生产依赖隔离对照（3 个真实 PikPak 样本，8/8 分卷全量原件回下验证通过，含 `volumes-audio.ts` 32.000s 完整音轨覆盖；注：Docker 镜像 `--image-tar` 实机未在本轮执行，NIC 链路 `wire_bytes=null` 未采集）已完成净流量评估与逐项决策，获准采用方案 A 默认启用 `PIKPAK_FMP4_SPLIT_FANOUT=3` 与 `PIKPAK_FMP4_CONTINUOUS=true`，其余五项开关维持保守默认值（`SIZING=observe`、`EARLY_CLOSE=off`、`REUSE_INPUT=false`、`PREFIX_REPAIR=false`、`STAGING=false`）。详细数据与未覆盖缺口见 [混合批次验收说明](../../tests/e2e_live/README.md)。

### 2.3 测试沙箱隔离红线
测试套件由 `tests/conftest.py` 严格沙箱化：全量运行 `uv run pytest` 后，`data/` 与根目录不得产生任何新增的 `.session`、`.db`、`-wal` 或临时下载文件。

---

## 3. 分场景验收清单

下表列出选定场景与测试入口。R、A、L 表示执行方式，实际通过或跳过以对应运行的 pytest 报告为准。H 需要实机记录，“待验证”表示尚未确认对应的可执行断言。

### 模块 A：切片策略配置全链路 (`E2E-CFG`)
| 编号 | 优先级 | 目标与场景 | 处置 | 覆盖与判定依据 |
| :--- | :---: | :--- | :---: | :--- |
| `E2E-CFG-01` | P0 | 前端策略选择器动态显隐 | **待验证** | `tests/e2e_ui/test_ui_pikpak.py` (E2E-UI-12)，目前固定跳过 |
| `E2E-CFG-02` | P0 | 提交载荷契约与非 split 过滤 | **待验证** | `tests/e2e_ui/test_ui_pikpak.py` (E2E-UI-12)，目前固定跳过 |
| `E2E-CFG-03` | P1 | 后端非法策略枚举拦截 (422) | **R** | `tests\api\test_pikpak_api.py::test_schema_validation_422` |
| `E2E-CFG-04` | P0 | 参数持久化与调度器透传 | **R** | `tests\api\test_pikpak_api.py` + `tests/services/test_task_strategies.py` |
| `E2E-CFG-05` | P1 | 任务级策略覆盖全局设置不回写 | **R** | `tests/services/test_task_strategies.py` |
| `E2E-CFG-06` | P1 | 缺省策略回落与数据库自愈 | **R** | `tests\api\test_settings_api.py::test_pikpak_default_split_strategy_database_self_healing` |
| `E2E-CFG-07` | P1 | 设置中心热生效（新任务生效/旧任务锁定） | **R** | `tests\api\test_settings_api.py` + `tests/services/test_task_strategies.py` |
| `E2E-CFG-08` | P2 | 设置项非法值双端拦截 (400) | **R** | `tests\api\test_settings_api.py` |
| `E2E-CFG-09` | P2 | 非法 `SPLIT_STRATEGY` 启动期快速失败 | **L** | `tests/e2e_live/test_00_preflight.py::test_invalid_split_strategy_fails_fast`，需 `E2E_LIVE=1` 且禁用 xdist，验证非零退出和允许值提示 |
| `E2E-CFG-10` | P1 | `raw` 硬切策略生成 `.part001` 二进制形态 | **L** | `tests/e2e_live/` (E2E-LIVE-11) |

### 模块 B：VSSE 零重编码主通道 (`E2E-VSSE`)
| 编号 | 优先级 | 目标与场景 | 处置 | 覆盖与判定依据 |
| :--- | :---: | :--- | :---: | :--- |
| `E2E-VSSE-01` | P0 | 标准 faststart MP4 主通道全流程（零 ffmpeg） | **L** | `tests/e2e_live/` (E2E-LIVE-07)；日志断言 `🚀 VSSE 分卷发布成功` |
| `E2E-VSSE-02` | P0 | rear-moov（moov 后置）先拉尾部两遍解析 | **L** | `tests/e2e_live/` (E2E-LIVE-08) |
| `E2E-VSSE-03` | P0 | 非标 box 布局熔断降级至 fMP4 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-VSSE-04` | P0 | DTS/AC3 音频 pre-flight 自动路由至 fMP4 | **L** | `tests/e2e_live/` (E2E-LIVE-10) |
| `E2E-VSSE-05` | P1 | 非白名单视频编码降级路由 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-VSSE-06` | P0 | 分卷独立可播性与三端拖动 | **H** | 承接为 H-01 实机感官体验 |
| `E2E-VSSE-07` | P0 | 切点音画同步与帧级连续性 | **H** | 承接为 H-02 实机感官体验 |
| `E2E-VSSE-08` | P2 | 分卷封面继承与元数据提取 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-VSSE-09` | P1 | 512KB 分块缓存失效自愈重拉 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-VSSE-10` | P1 | VSSE 样本表解析与合成内存微基准（100k+100k AV 生命周期 `tracemalloc` 峰值 < 15 MiB，不含上传侧独立 Ring Buffer） | **R** | `tests/pipeline/test_vsse_acceptance_benchmark.py::test_benchmark_peak_memory_single_task_av_under_15mb` + `scripts/benchmarks/bench_iso_bmff.py` / `bench_vsse_pipeline.py`（见 [STREAMING_AND_SPLITTING.md §3.1](../architecture/STREAMING_AND_SPLITTING.md#31-vsse--iso-bmff-可复现微基准实测)） |

### 模块 C：fMP4 全能保底通道 (`E2E-FMP4`)
| 编号 | 优先级 | 目标与场景 | 处置 | 覆盖与判定依据 |
| :--- | :---: | :--- | :---: | :--- |
| `E2E-FMP4-01` | P0 | MKV + AC3 音轨转码全流程 | **L** | `tests/e2e_live/` (E2E-LIVE-10)；音质听感承接为 H-03 |
| `E2E-FMP4-02` | P0 | 尾块前瞻保护（防止末卷 < 512KB 触发 Telegram 报错） | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-FMP4-03` | P0 | 分卷中途失败时的孤儿消息原子回滚 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-FMP4-04` | P1 | 动态重规划（体积超限自动增容分卷数） | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-FMP4-05` | P1 | Telegram FloodWait 退避与重试 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-FMP4-06` | P1 | 全局 FFmpeg 并发硬上限保护 | **L** | `tests/e2e_live/test_02_split_channels.py` (E2E-LIVE-12) |
| `E2E-FMP4-07` | P2 | CDN 直链 Range 预检失败快速报错 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-FMP4-08` | P1 | 直链过期 JIT 自动换链刷新 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| `E2E-FMP4-09` | P1 | VP8 等不可转码格式降级至 raw | **待验证** | 待补充能验证此场景的断言及运行记录 |

### 模块 D~I：业务核心、调度策略与发布语义
| 模块与编号 | 优先级 | 目标场景 | 处置 | 覆盖与判定依据 |
| :--- | :---: | :--- | :---: | :--- |
| **`E2E-TASK-01`** | P0 | 双量纲进度（条目数 + 字节数）单调推进 | **A** | `tests/e2e_ui/test_ui_tasks.py` (E2E-UI-02) |
| **`E2E-TASK-04`** | P0 | 任务操作全矩阵（暂停/恢复/重试/取消） | **待验证** | 待补充能验证此场景的断言及运行记录 |
| **`E2E-TASK-05`** | P1 | 外键强约束与账号解绑级联阻断 | **待验证** | 待补充能验证此场景的断言及运行记录 |
| **`E2E-TASK-06`** | P1 | FloodWait 倒计时横幅响应式展示 | **待验证** | `tests/e2e_ui/test_ui_pikpak.py` (E2E-UI-04)，目前固定跳过 |
| **`E2E-TASK-07`** | P2 | 任务日志终端关键词过滤与导出契约 | **A** | `tests/e2e_ui/test_ui_tasks.py` (E2E-UI-08) |
| **`E2E-STRAT-01~05`** | P0 | 五类任务策略执行器冒烟 | **R** | `tests/services/test_task_strategies.py` + `tests/e2e_live/test_01_five_types.py` |
| **`E2E-STRAT-06`** | P0 | 进程重启恢复与断点续跑（旧自动恢复演练已停用） | **待验证** | `tests/e2e_live/test_05_resilience.py` |
| **`E2E-SET-01`** | P0 | 设置中心六标签页独立提交与状态保持 | **A** | `tests/e2e_ui/test_ui_storage_settings.py` (E2E-UI-11) |
| **`E2E-PUB-01`** | P1 | 发布失败自动原位发送 ⏳ 占位海报卡 | **L** | `tests/e2e_live/` (E2E-LIVE-14) |
| **`E2E-PUB-02`** | P1 | 占位卡原地 Edit 编辑自愈（消息 ID 保持不变） | **L** | `tests/e2e_live/` (E2E-LIVE-14) |
| **`E2E-PUB-04`** | P1 | PikPak 结构化归档保留目录层级 | **L** | `tests/e2e_live/` (E2E-LIVE-19) |
| **`E2E-MISC-01`** | P1 | 会话路径严格归一至 `DATA_DIR` | **L** | `tests/e2e_live/test_05_resilience.py` (E2E-LIVE-20) |
| **`E2E-FLOW-01`** | P0 | 4.5GB 超限大文件全链路真实发布 | **L/H** | `tests/e2e_live/` + H-01/H-02 |
| **`E2E-FLOW-03`** | P1 | 真实断网恢复韧性 | **H** | LIVE-18 自动化占位跳过，执行上方 H-08 的两阶段实机验收 |

---

## 4. UI 自动化用例规格清单 (`tests/e2e_ui/` 真源)

`tests/e2e_ui/` 套件中的 19 条用例严格与下表断言契约保持单点对应：

| 编号 | 目标测试模块 | 验收断言清单 | 环境要求 |
| :--- | :--- | :--- | :--- |
| **E2E-UI-01** | 全局导航冒烟 | 8 大主页面均渲染；控制台无红色异常；页脚与接口版本号三处一致 | 本地-dummy |
| **E2E-UI-02** | 双量纲任务进度 | 列表与抽屉同时呈现条目数与字节数；进度单调不减；无 0→100 锯齿回退 | 本地-live |
| **E2E-UI-03** | 性能指标与并发调节 | 实时速率与 ETA 有效；通道矩阵点亮；并发数滑块调节并与 REST 回显一致 | 本地-live |
| **E2E-UI-04** | FloodWait 横幅 | 列表与抽屉倒计时同步递减，归零后横幅平滑消失并恢复进度推进 | 固定 SKIP |
| **E2E-UI-05** | PikPak 双速率图表 | 仪表盘同时展示 Telegram 上传与 PikPak 下载双速率；抽屉呈现双曲线 | 固定 SKIP |
| **E2E-UI-06** | 任务抽屉状态隔离 | 多个运行中任务交替切换无数据串台；路由切换往返后选中态正常 | 本地-live |
| **E2E-UI-07** | 抽屉三 Tab 保活 | 实时指标、元数据、专属诊断三 Tab 切换数据不重新请求白屏；占位状态翻转 | 本地-live |
| **E2E-UI-08** | 日志终端与导出契约 | 关键词收窄过滤有效；级别切换正常；导出文件名为 `task_log_<id>.txt` 且防重入 | 本地-dummy |
| **E2E-UI-09** | 创建页错误与表单保持 | 提交必然失败请求后呈现错误 Toast 且表单已填字段不被抹除 | 本地-dummy |
| **E2E-UI-10** | 存储页跨页与删除安全 | 跨页勾选计数保持；批量删除对话框包含跨页项；点击取消绝不执行删除 | 本地-dummy |
| **E2E-UI-11** | 设置中心六标签保存流 | 六标签独立切换回显正确；局部保存成功；非法值被前端与后端拦截 | 本地-dummy |
| **E2E-UI-12** | 切片策略选择器显隐 | 非切片策略隐藏引擎下拉；选可播切片出现三选项且提交载荷契约合法 | 固定 SKIP |
| **E2E-UI-13** | 创建表单 KeepAlive | 子视图间切换已填内容不丢失；账号下拉首项为系统自动调度 | 本地-dummy |
| **E2E-UI-14** | 主题与侧栏折叠持久化 | 深色/浅色主题弹窗配色一致；侧栏折叠状态在刷新后保持 | 本地-dummy |
| **E2E-UI-15** | 引导准入 OTP 闭环 | 受限态渲染引导屏；引导密钥经 `X-Bootstrap-Token` 头提交；OTP 验证通过后准入进入控制台 | Mocked |
| **E2E-UI-16** | 公网锁定与重检 | 业务 503 `console_locked` 触发锁定屏；未修复时重检保持锁定；服务端恢复后解锁回控制台 | Mocked |
| **E2E-UI-17** | 扫码登录通道 | QR 手机号起挑战；二维码本地 SVG 渲染无外链；`password_required` 转 2FA 密码提交后准入 | Mocked |
| **E2E-UI-18** | 双 Header 凭证注入 | localStorage 记忆凭据在刷新后自动注入 `X-API-Key` 与 `X-2FA-Token` 请求头 | Mocked |
| **E2E-UI-19** | 真实后端移动端零溢出 | ≤768px 视口连真实后端：任务中心移动卡片流渲染、详情抽屉高度受控、Dashboard 探针零溢出 | 本地-live |

---

## 5. 高级取证与调试附录 (Forensics & Appendices)

### 5.1 E2E 捕获模式 (`E2E_CAPTURE_MODE`)
在进行切片发布时，若需对切片产物进行逐字节比对取证，经授权后可在 `tests/e2e_live/.env` 中开启捕获模式：
```dotenv
E2E_CAPTURE_MODE=true
```

自启测试服务固定将捕获文件写到本轮 `<scratch>/e2e_capture/`。测试模板中的 `E2E_CAPTURE_DIR` 不会改变子进程路径。需要保留证据时在测试配置中设置 `E2E_LIVE_KEEP_SCRATCH=true`。仅未设置 `TG_RUNTIME_DIR` 时，应用允许通过 `E2E_CAPTURE_DIR` 覆盖默认的 `DATA_DIR/e2e_capture`。设置运行目录后，应用始终使用该目录下的 `e2e_capture`。

开启后，系统在发布超限视频时会为每个切卷留存 **源快照 (E1)**、**切分管道产物 (E2)**，并回拉 **Telegram 消息镜像 (E3)**。Live 验收在现有租约内复用已验证的 Reader。独立脚本仅接受下方指定的测试种子，持锁至断开连接并清理临时副本，请勿与 Live 套件同时运行。

独立脚本不会继承 pytest 从 `tests/e2e_live/.env` 载入的凭据。获得授权后，请在启动脚本的进程环境中单独设置 `E2E_TG_API_ID` 和 `E2E_TG_API_HASH`。脚本也支持 `--api-id` 和 `--api-hash`，注意避免凭据进入命令历史或日志。

```bash
# E3 是真实下载，另需明确授权、独占测试会话及 E2E_TG_API_ID 和 E2E_TG_API_HASH
uv run python scripts/e2e_tg_mirror.py --manifest <manifest> --session tests/e2e_live/private/reader.session
# 仅本地比对
uv run python scripts/e2e_compare.py --manifest <manifest>
```

独立脚本使用 `--task` 时需将进程环境 `E2E_CAPTURE_DIR` 显式设为对应测试轮次的捕获目录。捕获续写另由 #74 跟踪。

### 5.2 核心日志关键词速查
| 日志关键词 | 含义 |
| :--- | :--- |
| `🚀 VSSE 分卷发布成功` | VSSE 零重编码通道分卷发布成功（无 ffmpeg 进程） |
| `⚡ [CIRCUIT BREAKER] VSSE 熔断降级触发` | VSSE 遇到非标 box 触发安全熔断，无缝转由 fMP4 接管 |
| `自动路由至 fMP4 全能保底发布通道` | 音频格式为 DTS/AC3 等时前置正常路由（非故障） |
| `🎬 fMP4 切片完成` | 单个 fMP4 分卷零落盘管道封装完成 |
| `🔄 动态重规划分卷数由` | 运行时体积超限，自动重新切分卷数 |
| `✅ 已成功清理孤儿消息` | 任务中途失败时，已推送到频道的孤儿分卷被自动删除清理 |
| `⏳ 已发送失败占位卡` | 上传中断，在频道原位发布占位海报卡 |

### 5.3 数据库核查 SQL
```sql
-- 1. 检查最近任务的双量纲进度
SELECT id, task_type, status, processed_items, total_items,
       progress_bytes, total_bytes, concurrency_total, account_id
FROM task_queue ORDER BY created_at DESC LIMIT 5;

-- 2. 检查切片策略参数落库情况
SELECT id, json_extract(params_json, '$.split_strategy')   AS strategy,
           json_extract(params_json, '$.oversize_policy') AS policy
FROM task_queue ORDER BY created_at DESC LIMIT 5;

-- 3. 检查占位卡生命周期记录
SELECT * FROM placeholder_slots ORDER BY rowid DESC LIMIT 10;
```

---

## 相关文档

- [零落地流媒体中继与可播分卷切片引擎](../architecture/STREAMING_AND_SPLITTING.md)
- [统一发布流水线、全链路时序与占位卡自愈](../architecture/PUBLISH_PIPELINE.md)
- [系统全量环境变量与配置参考手册](../guides/CONFIGURATION.md)
- [开发者与贡献者指南](../../CONTRIBUTING.md)
