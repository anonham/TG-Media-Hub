# 分卷验收与旧版 E2E

## #85 单场景离线演示

#101 只提供离线工具。#102–#105 每轮另行提交方案并取得用户明确授权。普通 CI 运行下列回归和合成启动检查，不发起预检。

```bash
uv sync
uv run pytest tests/core/test_production_boundary.py tests/core/test_acceptance_offline.py tests/core/test_cleanup_ledger.py
uv run --no-dev python scripts/check_production.py
```

从仓库根目录执行。按 [.env.example](.env.example) 在同目录新建 `.env.offline`，写入下列虚构参数即可。每次只选一个场景和一种观测方式，无需任何凭据。控制器不导入 pytest，不收集旧套件，不启动服务。

```dotenv
E2E_SCENARIO=staging
E2E_SENDER=72
E2E_LIVE_TARGET_CHAT=-1001234567890
E2E_STAGE_CHANNEL=-1001234567891
E2E_LIVE_PIKPAK_REMOTE_DIR=/synthetic
E2E_MAX_BYTES=4096
E2E_MAX_SECONDS=15
E2E_MAX_MESSAGES=3
E2E_INJECTION=none
E2E_EVIDENCE_DIR=demo-staging
```

```bash
uv run python tests/e2e_live/acceptance.py --config tests/e2e_live/.env.offline --commit "$(git rev-parse HEAD)"
```

- `recovery` 记录补块与组装，`staging` 记录私有暂存，`volumes` 记录分卷与顺读，`batch` 记录混合恢复。暂存和混合恢复 必须填写独立暂存频道。只接受明确的发送身份、数字频道 ID 和固定合成样本范围。修改 `E2E_INJECTION=mock_ack` 并选择新目录，即可演示隔离进程内临时包装模拟 RPC 的确认方法。示例只展示统计与控制接口，具体故障由后续各 PR 实现。
- 在 `tests/tmp/demo-staging/` 查看 `baseline.json` 和 `candidate.json`。每组独立限制源读、上传和验证下载之和、单调时钟耗时及消息数。目录不可复用。按 Ctrl+C 或在本轮目录创建 `STOP`，下一个计费点停止，退出码 2，保留未完成报告。重复发布、损坏、越权、误删或未决证据丢失时立即停止并隔离现场。
- 报告始终标记 `offline=true`。两种模式分别演示未干预的正式产物报告和故障注入报告，指标来自假数据。示例命中、回退和 RSS 均无实测含义。链路字节未采集时填 null，应用请求净荷、确认净荷与验证下载单列。只发布白名单字段，不公开私有目录、账本、日志、账号、频道、地址、媒体及引用。
- 正式产物验收要求固定未经干预的候选镜像摘要或纯生产依赖源码。故障注入使用同一业务提交，记录控制器干预点、命中、额外 RPC 与开销。两者分别记录版本、依赖、样本摘要、开关、基线和候选、观测来源及缺口。控制器不提供 HTTP 控制路由。已有离线单镜像 `docker save` 归档时，可给生产检查传 `--image-tar <归档路径>`，逐层核对应用文件、命令、用户及工具。常规 CI 检查构建输入和干净源码，实际构建另验。

## 准备测试环境

从仓库根目录执行 [prep.py](prep.py)。不导入应用设置，不读仓库根目录的 `.env`、业务会话或用户目录的 PikPak 登录态。默认只做本地检查或预览，退出码 2 表示失败。任何真实账号、会话、网络预检、上传和清理都须先取得当轮授权。

```bash
uv run python tests/e2e_live/prep.py fix-acl --root tests/e2e_live
uv run python tests/e2e_live/prep.py make-sample --profile recovery --output-dir tests/tmp/synthetic
uv run python tests/e2e_live/prep.py doctor --root tests/e2e_live
```

1. `fix-acl` 加 `--apply` 创建或收紧 `private/`、`tests/tmp/`、`tests/.tmp/` 及已存在的专用 `.env`、`sender.session`、`reader.session`。不递归改写历史文件。POSIX 使用 0700/0600，Windows 仅给当前用户、SYSTEM 和本地管理员授权。拒绝链接、共享文件或遗留会话锁。
2. 可直接放置独立测试输入，或使用 `init-env --root tests/e2e_live --sender-session <专用文件> --reader-session <另一个专用文件> --target <发布频道> --stage <暂存频道> --remote-dir /synthetic --sender <用户数字ID>`。两份输入须关闭、权限私有，位于同一磁盘的仓库外或 `tests/e2e_live/private/`。仅加 `--apply` 才移动文件并新建配置，不覆盖已有文件。遇到部分失败先保留源和目标，核对后再处理。
3. 可用 `--settings tests/e2e_live/private/seed.env` 显式提供 `E2E_TG_API_ID`、`E2E_TG_API_HASH`、`E2E_TG_BOT_TOKENS`、`E2E_TG_DEFAULT_PHONE`、`E2E_PIKPAK_TOKEN`。缺项在测试配置中手工补齐。省略 `--sender` 时必须给出专用手机号，且发送会话实体缓存中只能有一个匹配用户。缓存只能辅助填写，联网后仍须核实账号。预算和开关另按 [.env.example](.env.example) 填写，准备工具不授予任何运行权限。
4. `doctor` 只读校验专用配置、频道去重、目录和文件权限、会话锁、SQLite 旁文件和不同的授权密钥。Windows 探测独占打开，POSIX 检查文件锁。没有锁不能证明其他进程未持有授权副本，仍须人工确认独占。不会探测业务端口、扫描进程或自动修复。
5. `make-sample` 加 `--apply` 才在显式指定的 `tests/tmp/` 下用 FFmpeg 生成文件。再次执行校验清单和 SHA-256，不覆盖不匹配的文件。用 ffprobe 读取关键帧，用 `plan_video_fmp4_parts` 预演，默认 `--limit-mib 8` 仅影响预演。按时长比例估算每卷字节数，不能证明实际切点或优化命中。测试服务阈值需另行显式设置。输出中的上传模板仅说明参数格式，需在隔离凭据环境中替换目录 ID。

| 样本 `--profile` | 内容与用途 |
|---|---|
| `recovery` | 超过 10 MiB 的 H.264 + AAC MP4，低阈值双卷对照 |
| `staging` | 较长 MP4，供子卷等待与暂存对照 |
| `volumes` | 固定帧率、闭合 GOP、无音轨 H.264 TS |
| `volumes-audio` | H.264 B 帧和 AAC 的 TS 回退对照 |
| `batch` | 多卷 MP4，和其他样本组成混合批次 |

### 联网操作单独授权

以下入口默认关闭。均要求进程设置 `E2E_LIVE=1`，禁止 CI 和 xdist，不能用配置文件开启。授权范围须涵盖按路径逐级列举父目录。PikPak CLI 只用测试配置中的 PAT 和临时 `PIKPAK_DIR`。原始命令输出、密钥、频道、私有文件路径和真实 ID 不进报告。

- `doctor --online --sample <单个文件名>` 另需 `E2E_PREP_DOCTOR_APPROVED=1`。在独占租约下串行连接临时会话副本，检查发布频道及已配置暂存频道的发、编、删权限，断开后销毁副本，不回写原会话。检查 PikPak 账号信息、隔离目录和指定样本的完成状态。不会发帖、改权、上传或删除。
- `make-sample --apply --upload` 另需 `E2E_PREP_UPLOAD_APPROVED=1`、`--root tests/e2e_live`、`--folder-id`、`--sha256` 和正整数 `--max-bytes`。核对目标目录 ID、样本摘要、源文件大小和同名冲突，仅尝试一次，结果不明先对账。源大小上限不涵盖 CLI 内部重试或链路开销。

## 共享夹具与验证范围

| 模块 | 使用边界 |
|---|---|
| `round_context`、`round_budget` | 按功能域核准身份和开关，按轮累计时间、净荷、消息和编辑次数。按完整有序样本集预留服务预算 |
| `service_arm`、`server_proc` | 隔离源码服务。只放行该功能域的开关值，私有暂存的频道和身份仅来自测试配置。恢复组始终禁止暂存 |
| `publish_submission`、`delivery_journal`、`round_cleanup` | 按账号、目标、完整有序文件列表和任务差集匹配唯一提交。暂存和发布分开核对，观察结果不授予删除权限 |
| `target_verify` | `verify_stage_messages` 核对独立水位与暂存媒体，`verify_batch` 按文件和预期卷集合核对完整批次。未决任务保留原账本 |
| `synthetic_media`、`range_source`、`fake_telegram` | 合成视频、带重读计数的回环字节范围请求、内存 MTProto 模拟。回环响应字节只用于模拟，不代表实际链路流量 |
| `reporting` | 汇总含失败尝试在内的传输日志。上传包含补块，确认净荷、验证下载和不可测的链路流量分列。仅对相同观测类型、相同完整交付摘要计算差额 |

#103–#105 在此提供共用工具和离线回归，真实场景仍待逐轮授权和验收。`E2E_SCENARIO` 只供离线演示，实测配置留空。进程开关按功能域分别为 `E2E_RECOVERY_APPROVED`、`E2E_STAGING_APPROVED`、`E2E_VOLUMES_APPROVED`、`E2E_BATCH_APPROVED`，各自独立。旧阶段开关不会启用新入口。升级测试配置时以新模板为准，服务组预留改用 `E2E_SERVICE_ARM_BYTES`，额外组装延迟改用进程变量 `E2E_ASSEMBLY_DELAY_TIERS_S`。保留 #102 的 B1–B17 场景编号供历史证据对照。

```bash
uv run pytest tests/core/test_acceptance_domains.py tests/core/test_prep_offline.py tests/core/test_telegram_recovery_offline.py
```

## 授权与清理边界

真实预检、接入会话、停机或重启、样本、账号、独立私有频道、发帖、编辑、删除、暂存回收、归档及限额须逐项确认。确认发送和回读身份、频道权限、独占会话、空库、网络与停机窗口后才能实施。缺少权限或账本时拒绝操作。attach 无法证明服务历史、会话和数据库归属，当前拒绝接入。单场景入口没有真实执行模式。

后续控制器为每轮每任务创建 `harness/round_cleanup.py` 的 RoundLedger，日志目录放在 scratch 外。提交时固定轮次、任务、账号、实际发送身份及目标，按 RPC 结果调用 observe 区分 new、edit、stage、unknown。取消后、任务或目录删除前调用 snapshot，等待写入与迟到回执完成。先核对任务状态、分卷计划、历史、目录、占位、暂存依赖与独立回执库。水位、同名或相同媒体不能授权删除。

停止写入后仅给 recover 传本轮授权回执集合。readback 必须独立确认账号、频道、消息和媒体，返回 match、absent 或未决。暂存走业务回收回调，普通删除回调只在明确成功时返回 True。未结算、冲突、未知、依赖或清理失败均保留现场。用相同 scope、数据库和 `resume=True` 重开，复核已消失的消息，重试清理不再发布。旧 raw / VSSE 只持久化末条 ID，形态检查不授权回收其余消息。已结算的分卷映射未保存发送标记，需在结算前另存 token 才能独立核对其值。

恢复时先停止写入者。账本加独占锁后重新加载最新记录，遇到回执库不可读或热日志时停止，由隔离数据库的所有者完成恢复后重试。暂存消息已消失仍须由依赖服务确认释放，`retire_stage(row, remote_absent=True)` 只处理业务依赖，不重复远端删除。服务已提交、账本尚未确认时，保留的归档行或 `confirm_retired(row)` 返回的独立持久化证明可确认完成。查不到暂存行本身不能证明清理成功。

## 旧版 live 和 UI 套件

仅供**另行授权的单项测试**。使用 `uv sync` 安装开发依赖。测试模板复制为 `tests/e2e_live/.env`，填写测试专用身份和目标，留空 E2E_SCENARIO。真实测试还要求进程开关 `E2E_LIVE=1` 或 `E2E_UI=1` 及 `pytest --e2e-config`，禁用 xdist 和 CI。用 pytest 的具体文件和函数节点选择用例。不得为 #85 运行整套旧测试。旧的自动恢复演练与空库要求冲突，已停用。仅 Mock UI 可用 `E2E_UI_MOCKED=1` 单独运行。

自启只使用 `tests/e2e_live/private/` 中独立授权、已关闭且专供本套件的 sender.session 与 reader.session。严禁业务数据、同一授权的副本或其他进程并用。两者用 sessions.lock 独占，遗留锁需先人工排除冲突。每轮在 tests/.tmp 或 tests/tmp 新建目录和数据库，持久化关闭自动恢复，在启动前和子进程内复查。UI 还需独占本机 8500 和 5173 端口。不会自动停服或读取业务锁。

专用目标使用 `-100` 加十位数字或 `https://t.me/c/<十位数字>/<消息号>`，发布、转发和暂存频道必须不同。启动就绪前核对默认账号与测试配置的 `E2E_SENDER`。不要使用用户名或公共链接。

旧套件默认清理已登记任务及消息。`E2E_LIVE_KEEP_MSGS=true` 只保留消息，任务仍会清理。`E2E_LIVE_KEEP_SCRATCH=true` 保留工作目录，取证时应开启。清理冲突或异常会保留 scratch。同级私有目录 `<scratch>.evidence/` 内分别保存回执快照、删除任务前的候选清单与待清理消息。候选清单只供复核，不能直接用作删除授权。删除任务前还会写入与本轮数据库、任务、发送者和频道水位绑定的独立记录。响应丢失且任务已消失时，重试仅恢复匹配的记录并检查其他归属。任务仍在时重新发现，不沿用先前的删除范围。Live 收尾遇到删除超时、连接中断或服务端错误时会额外查询一次任务状态。只有 API 和隔离数据库均确认任务消失、删除记录匹配且归属无冲突时才继续。仍有任务未清理时，可以回收其他已退出任务的独立产物和无依赖的搭台消息。归属不明、存在引用或无法确认的消息留待复核。

清理证据、离线报告和 scratch 会话副本使用私有目录和文件。POSIX 下新建目录和文件分别使用 0700 和 0600 权限。Windows 下检查所有者和访问控制列表，仅允许当前用户、已验证的所有者、系统和本地管理员访问。

实网入口会在读取测试配置或打开专用 Session 前检查文件权限。权限过宽时停止，保留原文件和权限。请将配置、会话、样本和证据放在被忽略的私有位置。合成媒体样本不逐个检查访问控制列表，离线示例配置仅供虚构数据使用。

新建 PikPak fMP4 分卷与生产共用分页代理，无需额外开关。离线回归可在仓库根目录运行 `uv run pytest tests/core/test_fmp4_transfer.py tests/pipeline/test_volume_recovery.py tests/core/test_telegram_recovery_offline.py`。受控部署验证时对同一组授权样本核对媒体输出、代理源读取、上传与确认字节、预读浪费、耗时和容器内存峰值。仅保留脱敏计数。前缀补块与上传输入复用默认保持关闭（`PIKPAK_FMP4_PREFIX_REPAIR=false`、`PIKPAK_FMP4_REUSE_INPUT=false`）。

### Telegram 恢复（#102）精准补块、输入复用与未知回执实测套件

- 入口为 `tests/e2e_live/test_telegram_recovery.py`，双重门禁控制（必须同时设置进程级 `E2E_LIVE=1`、`E2E_RECOVERY_APPROVED=1` 并显式传入 `--e2e-config`），普通 CI 默认跳过。
- 复用组件：
  - `tests/e2e_live/harness/target_verify.py`：独立目标频道消息核对（零重复、零越界消息）与原始 Document（`thumb=None`）SHA-256 / `ffprobe` / `ffmpeg -xerror` 解码与拖动校验，供 Telegram 恢复 与 私有暂存 共用。
  - `tests/e2e_live/harness/rpc_faults.py`：仅隔离测试进程内的 `MTProtoSender.send` / `TelegramClient._call` 线级 RPC 遥测与故障注入，将原始块、补发块、封面、组装、发送、编辑与回读分项计数并计入 Telethon 内部重试。
- `test_recovery_production_artifact_compare` 以 pytest 解释器启动未注入的源码服务，仅接受单个已授权的隔离样本，预期交付第 1、2 卷。两组核对文件 ID、名称和大小，禁止额外捕获。报告为 `uninstrumented-source`。单独的无开发依赖启动检查无法证明发布使用了同一依赖环境。B7 零延迟组保留上传钩子，归入 `instrumented-control`，不得与未注入组混算。
- 冷启动时使用测试专用的 `E2E_SENDER` 和 `E2E_TG_DEFAULT_PHONE`。仅源码服务对照组显式选择复制凭据。该组每次启动独立生成 API Key 和 2FA 凭据。未设置 `E2E_PIKPAK_TOKEN` 时，允许从隔离目录 `tests/e2e_live/private/pikpak/` 读取白名单凭证，不接触用户主目录。Telegram 恢复 拒绝启用暂存、覆盖暂存频道或发送者。
- 按批准的范围设置正整数 `E2E_MAX_BYTES`、`E2E_MAX_SECONDS`、`E2E_MAX_MESSAGES`。有编辑时另设 `E2E_MAX_EDITS`。同一 pytest 调用中的所有 Telegram 恢复 组共享额度。插桩组在发送分块、补块、封面、发帖及编辑前计入尝试，原件按每次下载前声明的大小预留。未知结果不退款。预算单位为应用净荷，不包括协议开销。进程变量 `E2E_ASSEMBLY_DELAY_TIERS_S` 默认 0，额外延迟必须在授权时间内。
- 未注入源码服务根据账号档位、分卷阈值和 90% 安全余量筛选双卷 MP4，每组提交前预留六条消息（两卷各允许二分及一张目录卡）以及 `E2E_SERVICE_ARM_BYTES` 字节，默认 0 不允许提交。预留量必须覆盖源读、上传、封面及重试。轮询和退出时检查已输出的分卷日志，超额或数据不完整即停止。外部控制器无法在子进程每个 RPC 前限额，也无法撤回在途请求。若授权要求消息或流量硬上限且无独立强制限制，禁止运行源码对照。预留与实测净荷分列，勿直接相加。
- 私有证据按 `tests/tmp/<E2E_EVIDENCE_DIR>/<run>/` 分轮。创建标签目录或本轮目录下的 `STOP` 文件可在下一检查点停止。客户端断开各有最多 5 秒独立收尾时间，不延长发布或删除授权。异常跳过剩余组且不删除消息，保留原 scratch、主库、独立回执库及其日志，私有文件不得公开。若需跨进程继续清理，停止写入后使用原库、相同 Scope 及独立核准的回执集合调用 `Trial.resume(...)` 和 `recover(reader)`。缺少 approved.json 时，先停止所有写入并人工核对原库和回执暂存库。仅当任务已结算且无未决项，才可用 Trial.reconcile(root, db, scope, approved, reader, quiescent=True) 重建批准。approved 是独立核准的完整 new 回执到消息正文 UTF-8 SHA-256 的映射。该步骤不删除消息。缺少已结算历史的控制帖保留人工处理。源码组提交前写入私有 submit_pending.json。响应未知时停止服务，仅将唯一匹配的新任务绑定到 scope.json，禁止重发。进程中断后可在确认写入停止后用原目录及原 Trials 配置调用 publish_submission.bind(root, trials, quiescent=True)。绑定不授权删除。人工核对时仅允许补建空目录或仅含锁文件的未初始化账本。目标水位只用于发现异常。删除前后均需独立核对，响应丢失时优先读回。B1、B16 单独核对本轮直接创建的控制消息。保留消息或未决操作时保留恢复现场。
- 完整验收按预期卷集合核对。负对照分别检查留置、暂停、取消状态。下载校验按卷、上传代次、文档 ID 关联同一次输出。报告的额外主流运行次数不等于源重读字节，复用估算仅在同一上传输入重新组装成功时记录，不代表净流量收益。B10 为同进程重连，完整进程重启仍待验证。

### 私有暂存（#103）双频道暂存、引用刷新、原位补发与独立回收实测套件

- 入口为 `tests/e2e_live/test_private_staging.py`，双重门禁控制（必须同时设置进程级 `E2E_LIVE=1`、`E2E_STAGING_APPROVED=1` 并显式传入 `--e2e-config`），且必须同时配置两个互异的专用私有广播频道 `E2E_LIVE_TARGET_CHAT` 与 `E2E_STAGE_CHANNEL`（均不同于中转群，无公开用户名、关联讨论组或防转发限制，发送者与只读账号均具备发、编、删权限），普通 CI 与 xdist 默认跳过。
- 复用与扩展组件：
  - `tests/e2e_live/harness/private_staging.py` 与 `tests/e2e_live/harness/staging_expectations.py`：离线与实网共用全栈场景运行器（C1–C11）及独立不变量断言；对应离线回归见 `tests/core/test_private_staging_offline.py` 与 `tests/pipeline/test_private_stage.py`（含 C12 九类准入/权限/中转重合拒绝与 Telegram 每读 `file_reference` 旋转回归）。
  - `tests/e2e_live/harness/rpc_faults.py`、`delivery_journal.py`、`target_verify.py`、`service_arm.py`：注入期间，目标频道单列发帖、编辑和读回 RPC，暂存频道单列发帖、读回、搜索和删除 RPC。`delete_rpcs` 是拦截期间的删除总数，不能据此确定目标清理次数。未单列的操作不能记作零次。两频道的发送观测分存于 `sends.jsonl` 和 `stage_sends.jsonl`。暂存消息始终由业务服务核对依赖后回收，禁止直接删除。
- `test_staging_production_artifact_compare`（Track 1）以未注入源码服务对照 `PIKPAK_FMP4_STAGING=false` 与 `true`（仅接受单个隔离远端 MP4 样本，如 `staging.mp4`，`auto_cleanup_mode=none`），独立检查两频道水位与残余，若未自然触发等待分卷则标记 `natural_staging_observed=false` 与 `sample_insufficient=true`。默认要求两组暂存残留为零。显式保留消息时（`E2E_LIVE_KEEP_MSGS=1`），仅候选组可保留与业务库存、独立读回一致的暂存消息。基线仍须零暂存。该开关不取消 Track 2 场景内必需的业务回收。
- 故障注入组（Track 2，C-G1 / C-G2 / C-G3）按进程变量 `E2E_STAGING_WAIT_TIERS_S`（默认 `0`）附加真实等待档位（如 `60`）；若真实 `file_reference` 未在该档位内自然过期则诚实标注 `sample_insufficient=true`。原件验真下载原始 `Document`（`thumb=None`）核对 SHA-256 与 `ffprobe`/`ffmpeg -xerror`。生产默认值保持 `PIKPAK_FMP4_STAGING=false`，且私有暂存位置始终须由使用者显式配置。

#### 中断后的双频道恢复

只在获准的清理范围内操作。停止所有写入者，独占原试验目录和会话，使用原隔离数据库、原账号、原双频道和同一 `Scope`。先核对私有发送日志、数据库库存和两频道消息。水位和发送日志仅供发现待核对项。

1. 缺少 `approved.json` 时，用 `Trial.reconcile(root, db, scope, approved, reader, quiescent=True)` 重建。独立核准的映射应覆盖所有目标 `new` 和暂存 `stage` 回执，值为各自正文的 UTF-8 SHA-256。该步骤核验归属、两侧水位和实际读回，不执行删除。未结算、存在未核准的发送或缺失凭证时保留现场，转人工核对。
2. 已有批准时，传入完整的独立核准回执集合调用 `Trial.resume(root, db, scope, approved)`。普通 `recover(reader)` 无权直接删除暂存消息。需要回收时，在隔离测试进程中绑定原 `settings.DB_PATH` 和专用客户端，调用 `await private_staging.recover_staging_trial(trial, reader, sender)`。它先通过 `private_stage_service.review_stage` 回收暂存，再清理目标。读回已缺失时只核验缺失和释放业务依赖。
3. 业务回收成功后，私有目录中的 `retired_<mid>.json` 记录本轮回收证明。重试时若原业务行已移除，须有匹配的回收意图、持久化证明和缺失读回。缺少证明、晚到未知回执或旧记录无法将回收结果绑定到具体消息时，停止自动清理并人工复核。不要从空库存推断已回收。

### 动态分卷、提前收卷、连续顺读与播放质量（#104）实测套件

- 入口为 `tests/e2e_live/test_volumes_acceptance.py`，双重门禁控制（必须同时设置进程级 `E2E_LIVE=1`、`E2E_VOLUMES_APPROVED=1` 并显式传入 `--e2e-config`），普通 CI 与 xdist 默认跳过。
- 复用与扩展组件：
  - `tests/e2e_live/harness/media_quality.py`：面向下载或捕获的 fMP4 分卷校验 `sidx`、`mfhd=1`、`tfdt=0`、`ffprobe` 流结构、`ffmpeg -xerror` 全量解码、前/中/尾随机拖动、跨卷视频帧/包哈希连续性以及音轨覆盖、非静音 RMS 与音画预滚。
  - `tests/e2e_live/harness/volume_acceptance.py` 与 `tests/e2e_live/harness/volumes_expectations.py`：离线与实网共用全栈场景运行器（D1–D12）与独立不变量断言；对应离线回归见 `tests/core/test_volumes_acceptance_offline.py`。
- Track 1 的 `test_volumes_production_artifact_compare` 运行未插桩源码服务。`E2E_VOLUMES_SAMPLE` 指定隔离样本，自动源清理保持关闭。`E2E_VOLUMES_ARMS` 未设置时运行全部组，可指定 `baseline_fanout0_off`、`candidate_fanout3_observe`、`candidate_fanout3_early_close`、`candidate_fanout3_continuous` 的子集。空值、重复项和未知组会在传输前被拒绝。单组选取只保存单组证据。多组比较要求远端样本元数据摘要与大小一致，摘要不代表文件内容哈希。
- `E2E_VOLUMES_VERIFY_DOWNLOADS=1` 会回拉末组每一卷原始 Document。卷号集合、数量或媒体检查异常时保留失败证据，停止确认与自动清理。`E2E_LIVE_KEEP_MSGS=true` 只对末组生效。单卷解码通过不能证明整段音画连续，序列验证另查每轨起止相对视频的有符号偏移和总覆盖。
- Track 2 的 D1–D2 覆盖切分、预测、抖动和换链，D4–D7 覆盖提前收卷和回退，D8–D11 覆盖连续顺读、恢复和播放。D3 为离线降级检查，D12 在本机验证两种 B 帧布局的 AAC 反例。强制边界、尺寸上限、虚拟时钟与故障注入均记录为人为干预。`secondary_splits` 按实际拆分的父卷计数，包含提前收卷，`nested_splits` 仅统计非根父卷。
- D6 使用约 24 MB 的合成 TS 让保留前缀超过 10 MiB 缓存阈值。必须捕获同一文件在选定边界前的 Premium 等待以及已确认分片。实网重跑前请重新核算本轮流量与时间预算，原有审批和限额保持不变。
- `#104` 阶段保持生产默认值不变；最终默认启用策略已由 `#105` 汇总并经用户批准调整为方案 A（见下文）。

### 混合批次恢复、正式产物复验与逐项启用决策（#105）实测套件

- 入口为 `tests/e2e_live/test_mixed_batch.py`，双重门禁控制（必须同时设置进程级 `E2E_LIVE=1`、`E2E_BATCH_APPROVED=1`、`--e2e-config` 以及双独立私密广播频道 `E2E_LIVE_TARGET_CHAT` / `E2E_STAGE_CHANNEL`），普通 CI 与 xdist 默认跳过。
- Track 2 用独立的合成样本布局核对 E1–E7 的目标消息。E5 在关闭七项开关前检查未决状态，随后断开并重连同一进程内的客户端。E7 按源文件摘要、三组交付范围和时间边界核对，未下载的卷不作解码结论。
- Track 1 以独立原件为依据。以下配置只用于已获逐轮授权的服务对照，普通离线测试不需这些配置。

#### Track 1 样本与下载范围

将进程变量 `E2E_BATCH_MANIFEST` 设为本地 JSON 清单的绝对路径，与获准的合成原件放在同一目录。下例的摘要需替换成该原件的实际小写 SHA-256。卷号需在提交前独立确定。

```json
{
  "sample.ts": {
    "sha256": "替换为64位小写十六进制摘要",
    "baseline_all_off": ["1", "2"],
    "candidate_recommended": ["1", "2.1", "2.2", "2.3"]
  }
}
```

- 默认只选择清单中的文件。用 `E2E_BATCH_SAMPLES` 指定逗号分隔的文件名子集。按原件校验摘要、时长、逐帧内容及音轨。远端列表只用于匹配名称、目录、唯一文件 ID 和大小，元数据摘要不能证明内容一致。
- `E2E_BATCH_VERIFY_DOWNLOADS=1` 只授权范围内的候选组原件下载。基线组还需单独获准并同时设 `E2E_BATCH_VERIFY_BASELINE_DOWNLOADS=1`。每组下载前预留验证字节。允许下载的组可以省略该组卷号，依照原件核对逐卷容器、可解码性、定位、拼接后的完整帧序列、时长和各音轨覆盖、非静音及偏移。允许两组卷号不同。未下载的组必须提供预期卷号。只有两组内容均通过时才标为 `delivery_comparison=verified`。
- 仅接收超过对应账号分卷阈值的样本。按 90% 安全余量估算主卷数，按各组的扇出和深度上限预留子卷、目录卡、编辑失败后的追加和暂存消息。例如两个主卷、扇出 3、关闭暂存时预留 28 条消息和 28 次编辑。`E2E_SERVICE_ARM_BYTES` 预留单组净荷，`E2E_MAX_BYTES` 覆盖全部组及另计的验片下载。服务进程不拦截 RPC，轮询和终态按日志检查，可能滞后于实际传输。#102、#103 的历史对照显式关闭连续顺读，未指定扇出时固定为 0。
- `E2E_BATCH_ARTIFACT_MODE=source` 使用源码。`nodev_source` 每次对独立环境执行 `uv sync --frozen --no-dev` 并运行 `scripts/check_production.py`。`docker` 还需 `E2E_BATCH_DOCKER_IMAGE` 指向本机镜像，按相同不可变镜像 ID 导出、审计并启动，禁止拉取。支持 Windows Docker Desktop 或原生 Linux 本地 daemon。原生 Linux 验收进程和运行目录必须与镜像用户同为 UID 65532。拒绝 root、其他 UID、rootless 和 userns 重映射，不能通过额外 ACL 绕过。镜像导出前和挂载前均检查环境，确保停机后宿主可核验原库、WAL/SHM 和独立回执库。只挂载运行目录，读端会话留在目录外。
- Docker 运行期间，验收端通过 `docker exec -i` 以镜像用户打开原库，使用 `mode=ro` 和 `query_only` 读取 WAL，核对发送账号、分卷限额、提交前任务和返回的任务 ID。宿主机无需读取容器新建的 `0600` WAL/SHM 文件。停机后再从挂载的原库核对回执。若读取失败，保留现场核查，禁止忽略 WAL 或放宽数据库权限。
- 创建前在挂载目录外原子写入私有 `docker_cleanup_pending`，记录本地端点、daemon ID、所有权标签、容器名和阶段。取得完整容器 ID 后先写回再启动。若创建或移除结果不明、daemon 已变更或无法核对，保留标记、`sessions.lock` 和临时目录。
- 中断后先按标记定位原始端点，核对 `docker info --format '{{.ID}}'`、唯一标签和已知的完整容器 ID，再检查对应账本。若仍在创建且没有 ID，单次空列表无法排除迟到的容器。确认原请求已结束、容器已移除且会话不再占用后再释放锁。不得仅凭容器名称或另一个 daemon 上的查询结果清理。

#### 历史实测与本次离线修订

实测使用 `7bdc603` 加当时工作区的盲切冷探修复，显式指定开关。隔离生产依赖由冻结锁文件导出后安装，经 `scripts/check_production.py` 检查，以 `run.py` 和 `TG_RUNTIME_DIR` 启动。未用默认配置重测，也未运行 Docker。以下数据保留当时的测量口径，本次修订只做离线验证。

| Track 1 三个样本合计 | 全关基线 | 候选组 | 观测范围 |
|---|---:|---:|---|
| 目标卷回执 | 8 | 8 | 两组均为 2+3+3，均未产生子卷，无法据此量化扇出收益 |
| 完整原件下载 | 0 | 8 | 仅候选组验片，验片下载 77,277,429 B 单列 |
| PikPak 源读 | 78,429,143 B | 78,406,073 B | 按文件代理汇总，下降 0.03%。基线未跟踪重复源读 |
| 本地代理服务量 | 168,751,115 B | 127,824,791 B | 下降 24.25%。无音轨 `volumes.ts` 下降 61.54%，该文件源读相同，FFmpeg 启动 3 → 1 |
| Telegram 请求净荷 | 112,427,521 B | 112,107,824 B | 含缩略图及重试，下降 0.28% |
| Telegram 确认净荷 | 77,279,241 B | 77,277,429 B | 与请求分列。未测 NIC 流量，`wire_bytes=null` |
| 耗时 / 峰值 RSS | 683.375 s / 198.66 MiB | 669.500 s / 202.78 MiB | 各一次观测 |

候选组 `staging.mp4`、`volumes.ts` 和 `volumes-audio.ts` 分别解码 840、960、960 帧。带音轨 TS 在这次逐卷回退中覆盖 32.000 s。该结果仅限此样本，保留 #104 的历史音频缺口。两组尚未按新规则核对完整内容，无法据此给出等价交付下的净节流结论。

Track 2 的 E1–E7 场景断言通过。E-G2 在 E4–E6 完成后因清理保护停止（`cleanup_failure`），随后按账本定向清理 46 条目标消息，最后核对双频道水位以上零残留。E1、E5 仅重连客户端。原 E5 在第一阶段已确认 MP4 第 2 卷，不能证明该卷在重连后才完成对账。两个暂存记录均已回收，逐条刷新未证实。E7 三组各见 9 条消息，未下载验片。回环源读总量下降 6.33%，不再按文件比例加权。旧计数器把部分小视频归入缩略图，历史视频确认字节不可用于比较。

方案 A 维持 `PIKPAK_FMP4_SPLIT_FANOUT=3`、`PIKPAK_FMP4_CONTINUOUS=true`。其余五项为 `PIKPAK_FMP4_SIZING=observe`、`PIKPAK_FMP4_EARLY_CLOSE=off`、`PIKPAK_FMP4_REUSE_INPUT=false`、`PIKPAK_FMP4_PREFIX_REPAIR=false`、`PIKPAK_FMP4_STAGING=false`。#102 的长延迟与自然缺块、#103 的自然引用过期、#104 的长时慢流触发以及三端客户端主观抽检仍未覆盖。

## 切片族样本制备（E2E-LIVE-06 ~ 17 前置）

切片引擎仅在 PikPak 流式发布通道生效（`PublishFolderRequest` 无 `split_strategy`，
本地超限按 走 skip + 占位卡）。harness 以低阈值注入启动（§9.0 提速裁决，
上传是 live 链路绝对瓶颈）。将下列值写入显式加载的测试配置文件。

```dotenv
E2E_LIVE_MAX_FILE_SIZE_MB=8
E2E_LIVE_PREMIUM_MAX_FILE_SIZE_MB=12
```

**约 12.5 MiB 的样本按 ~7.8 MiB（非 Premium）/ ~11.7 MiB（Premium）切分线稳定切 2 卷**
（样本须 > Premium 门限 12 MiB，否则账号切回 Premium 时不会触发切分）。

1. 用 ffmpeg 在本地合成四份小样本（约 12.5 MiB 各一，不入仓库）：

   ```bat
   ffmpeg -y -f lavfi -i testsrc2=size=1280x720:rate=30:duration=14 -f lavfi -i sine=frequency=440:duration=14 -c:v libx264 -preset ultrafast -crf 23 -pix_fmt yuv420p -c:a aac -shortest -movflags +faststart e2e_F1s.mp4
   ffmpeg -y -i e2e_F1s.mp4 -c copy e2e_F2s.mp4
   ffmpeg -y -i e2e_F1s.mp4 -c:v copy -c:a ac3 e2e_F3s.mkv
   ffmpeg -y -f lavfi -i testsrc2=size=1280x720:rate=30:duration=20 -f lavfi -i sine=frequency=440:duration=20 -c:v libx265 -preset ultrafast -b:v 6M -pix_fmt yuv420p -c:a aac -shortest -movflags +faststart e2e_F6s.mp4
   ```

   样本规格（计划书附录 B 尺寸演进）：F1s = faststart MP4/H.264/AAC；F2s = 同 F1s 但
   rear-moov（`-c copy` 重封装默认 moov 后置）；F3s = MKV/H.264/AC3；F6s = HEVC/AAC
   MP4（双轨制备：有既有 HEVC 源时优先 `-c:v copy` 截段）。
   旧 96 MiB 版本样本已废（低阈值下会切出 13 卷，破坏 [1/2][2/2] 断言），
   **重传远端时必须删除旧文件**。

2. 将四份文件经 PikPak 客户端上传到专用测试目录（不要与其他文件混放），
   并把目录路径设入 `E2E_LIVE_PIKPAK_REMOTE_DIR`（如 `测试/e2e_live`，支持多级）。
   用例以 `auto_cleanup_mode=none` 发布，网盘文件保持原状可反复执行。
   split/zero-disk 提交统一携带 `upload_concurrency=8 × upload_in_flight_per_connection=2`
   注入（默认 2×1 在低速网络下 ~0.2 MB/s 是 live 链路绝对瓶颈）。
3. **E2E-LIVE-17（capture 取证联动）** 额外需要 `E2E_LIVE_CAPTURE=1` 再启动套件：
   服务器进程注入 `E2E_CAPTURE_MODE=true`，为发布 item 留存 E1 源快照 + E2 分卷产物 +
   E3 TG 镜像三份证据，**磁盘成本 ≈3× 源体积/item**（96 MiB 样本约 290 MiB），
   随 scratch 目录一并回收。
4. **E2E-LIVE-19（结构化归档）** 需要 `剧集A/第一季/` 子目录结构，内含任一**小于当前
   `E2E_LIVE_MAX_FILE_SIZE_MB` 阈值**（默认 64 MiB，提速推荐 8 MiB）的视频文件（超阈值会被过滤跳过），例如：

   ```bat
   ffmpeg -y -f lavfi -i testsrc2=size=1280x720:rate=30:duration=10 -f lavfi -i sine=frequency=440:duration=10 -c:v libx264 -preset ultrafast -b:v 4M -pix_fmt yuv420p -c:a aac -shortest e2e_S1.mp4
   ```

   上传到 `剧集A/第一季/` 下。注意：该用例以 `auto_cleanup_mode=archive` 发布，
   文件将被移入**网盘根级 [已发布归档]/剧集A/第一季/**（产品标准归档落点，约 5 MiB
   残留可自行清理）；发布防重意味着同名同体积文件重跑会被跳过，重跑须更换文件名。

**V3 本地用例（E2E-LIVE-14 ~ 16）无需 PikPak 预置**：样本由 harness 以 ffmpeg 自动
制备（比特率定容，首次运行约 1-2 分钟，持久缓存在 `tests/tmp/e2e_live_samples`，
`E2E_LIVE_LOCAL_SAMPLES` 可覆盖），仅需 ffmpeg 在 PATH。

## 封面与准入样本制备（E2E-LIVE-24 ~ 27 前置）

- 本地封面/准入样本由 harness 以 ffmpeg 自动制备（幂等缓存于样本根目录）：
  `thumb_bright.mp4`（正常内容，E2E-LIVE-24 封面断言）、`thumb_black.mp4`（全黑片源，
  E2E-LIVE-25 近黑帧回退判别）、`admission_fake.ts`（TypeScript 文本伪装）、
  `admission_real.ts`（真 MPEG-TS）、`admission_clip.m4v`（MP4 内容挂 `.m4v` 后缀，
  三者共属 E2E-LIVE-26 本地准入族）。
- **E2E-LIVE-27（PikPak 远端准入）为 skip-if-absent**：需在 `E2E_LIVE_PIKPAK_REMOTE_DIR`
  远端测试目录预置 `*fake*.ts`（文本伪装件，**至少 816 字节**即 `MPEG_TS_MIN_REJECTION_BYTES = 204 × 4`，建议 ≥ 2 KiB；过小样本会触发远端校验 fail-open 而无法验证拦截）与真 `.ts`（`ffmpeg -f mpegts`
  产物）各一，命名含 `fake` 者按无效件断言；任一缺失该用例自动 skip。
- 封面断言口径：经 Telethon 只读缩略图下载（`thumb=-1`）+ Pillow 尺寸检查验证封面结构与归一化规格（`E2E-LIVE-24` 额外断言正常内容均值 > 40）。Telegram 会为带视频属性的消息服务端自生成预览，下载通道无法区分发送侧回退封面与平台黑帧，因此全黑片源与原地回填路径（`E2E-LIVE-25`）在 live 层以 `thumbs` 结构与规格断言为主，近黑回退语义由离线 `test_thumbnail_workflow` 锁定。

## 纪律

- 真实发送一律**串行**：套件内检测到 `PYTEST_XDIST_WORKER` 即整包 skip；
- 沿用应用自身节流（`send_delay_seconds` 走默认值，不调小）；
- **FloodWait 是预期产物**：`harness/tg_reader.py` 内置退避重试（`seconds + 1`，上限 3 次），
  触发型用例允许 SKIP，不算环境故障；
- 专用测试频道（`TEST_CHANNEL_LINK`）+ 备用账号，绝不触碰真实内容频道；
- 单日执行频次自控，出现风控征兆立即停跑。

## 故障排查

| 现象 | 处置 |
|---|---|
| 收集即 skip | `E2E_LIVE` 未设置（预期，CI 形态） |
| 服务器未就绪 | 检查独占目录下 server_stdout.log，确认测试账号和目标权限 |
| 启动被拒 | 核对显式测试配置、会话独占、空库和自动恢复设置，不复用已有工作目录 |
