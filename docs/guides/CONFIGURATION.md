# ⚙️ 系统全量环境变量与配置参考手册 (Configuration Reference)

本文档面向系统管理员与后端开发者，提供 TG-Media-Hub 全量环境变量、默认值、必填性、对应实现文件及配置陷阱的完整技术参考。

系统绝大部分环境变量在 `app/config.py` 中集中解析，部分模块自管变量（如 WAL 检查点参数）在其所属模块内按需读取。服务启动时优先读取宿主机已注入的环境变量；若缺失，则从项目根目录下的 `.env` 文件加载。

---

## 1. Telegram 核心凭据与账号连接池 (Telegram Credentials)

| 环境变量名 | 类型 | 必填 | 默认值 | 作用位置 / 对应文件 | 说明 |
| :--- | :---: | :---: | :--- | :--- | :--- |
| `TG_RUNTIME_DIR` | `str` | 否 | `""` | `app/config.py` | 仅进程环境有效。跳过根 .env，数据库、会话、锁和下载移入独立目录。该目录下的 .pikpak 与 upload_meta 覆盖容器及环境中的 PikPak 路径。拒绝仓库根目录、默认 data、downloads、static 及其子目录。启用时捕获目录固定在运行目录下，启动时递归检查运行目录中的敏感文件，downloads 子目录的内容按访问路径检查 |
| `TG_API_ID` | `int` | **是** | `None` | `app/core/client_manager.py` | Telegram 官方 API 编号（在 [my.telegram.org](https://my.telegram.org) 申请） |
| `TG_API_HASH` | `str` | **是** | `None` | `app/core/client_manager.py` | Telegram 官方 API 密匙 |
| `TG_BOT_TOKENS` | `str` | **是** | `""` | `app/core/client_manager.py` | 辅助 Bot 令牌列表，逗号分隔（推荐配置 4 个 Bot）。用于正式媒体发布轮换与小文件分流 |
| `TG_DEFAULT_PHONE` | `str` | 否 | `""` | `app/core/client_manager.py` | 默认 Userbot 登录手机号（国际格式，如 `+XX XXXXXXXXX`）。配置后首绑锁定该号码；留空时由已认证部署者在引导页指定 |
| `USERBOT_SESSION_NAME` | `str` | 否 | `userbot_session` | `app/core/client_manager.py` | 主 Userbot 的 `.session` 数据库文件名前缀 |
| `DEFAULT_TARGET_CHANNEL` | `str` | 否 | `-1009000000010` | `app/core/pipeline/pipeline.py` | 默认转存的目标私有/公开频道 ID 或 Username（占位值，请改为自己的频道） |

> [!IMPORTANT]
> 启动校验红线：若 `TG_API_ID`、`TG_API_HASH` 或 `TG_BOT_TOKENS` 缺失，`Settings.validate_required` 会在启动期快速抛出 `RuntimeError` 并中断启动。

---

## 2. Web 服务、网关与安全模型 (Web & Security)

| 环境变量名 | 类型 | 必填 | 默认值 | 作用位置 / 对应文件 | 说明 |
| :--- | :---: | :---: | :--- | :--- | :--- |
| `HOST` | `str` | 否 | `127.0.0.1` | `run.py` / `app/main.py` | FastAPI 监听地址。官方 Compose 显式设为 `0.0.0.0`。非回环绑定且空 Key 时，回环请求也会锁定 |
| `PORT` / `TG_PORT` | `int` | 否 | `8500` | `run.py` / `app/main.py` | Web 端口。本地启动若被占用自动顺延（最多 +20） |
| `DEBUG` | `bool` | 否 | `false` | `app/main.py` | 调试日志模式开关 (`true`/`false`) |
| `TG_BOOTSTRAP_TOKEN` | `str` | 否 | `""` | `app/api/auth.py` | 部署者受限引导密钥。使用独立的随机值，至少 16 个字符且包含至少 6 种不同字符，不能复用 `API_KEY`。受限态支持首次绑定或恢复已绑定但未通过验证的默认 Userbot，恢复时须匹配已绑定身份 |
| `API_KEY` | `str` | 公网部署 | `""` | `app/api/auth.py` | 控制台访问口令。空值仅允许符合本机豁免条件的请求访问业务。程序化访问受保护的 `/metrics` 与 `/openapi.json` 只需要 `X-API-Key`。默认 Userbot 验证通过前，业务不开放 |
| `CONSOLE_REQUIRE_API_KEY` | `bool` | 公网反代 | `false` | `app/config.py` | `true` 对整个实例禁用本机豁免，回环对端和缺少来源头的反代也执行公网认证。官方 Compose 显式开启。`false`、`0`、`no` 表示关闭，其余配置值均启用 |
| `SECRET_KEY` | `str` | 否 | `""` | `app/api/auth.py` | Web 2FA 会话 JWT (HS256) 签名密钥。留空时使用自动生成并保存到 `DATA_DIR/.web_2fa_secret` 的服务器密钥 |
| `TRUSTED_PROXIES` | `str` | 否 | `172.16.0.0/12,127.0.0.1` | `run.py` | 可信反向代理 CIDR 白名单，用于解析 `X-Forwarded-For`。严禁设为 `*` |
| `CORS_ORIGINS` | `str` | 否 | `""` | `app/main.py` | 允许跨域的 Origin 列表，逗号分隔；默认留空仅放行同源请求。使用默认 Vite 代理开发时（`changeOrigin: true`），需填入浏览器实际访问的开发来源（如 `http://127.0.0.1:5173`），且浏览器会话必须通过代理访问同源 `/api` 与 `/ws`（`SameSite=Strict` 不支持直接跨站会话）。仅添加完全受信任的来源（同主机其他端口加入白名单后会共享浏览器会话 Cookie） |
| `RATE_LIMIT_PER_MINUTE` | `int` | 否 | `120` | `app/api/auth.py` | 单 IP 滑动窗口限流阈值（次/分钟），$\le 0$ 表示禁用限流 |

> [!WARNING]
> **`TG_API_KEY` 别名已移除**：`.env` 中残留 `TG_API_KEY` 且未设置 `API_KEY` 时启动快速失败并提示改名。两者并存时启动成功并输出告警。

---

## 3. 传输协议栈与发布引擎 (FastTelethon & Pipeline)

| 环境变量名 | 类型 | 必填 | 默认值 | 作用位置 / 对应文件 | 说明 |
| :--- | :---: | :---: | :--- | :--- | :--- |
| `DOWNLOAD_PARALLEL_CONNECTIONS` | `int` | 否 | `8` | `app/core/fast_telethon/download_engine.py` | 极速下载并发 TCP 通道数（推荐 8） |
| `UPLOAD_PARALLEL_CONNECTIONS` | `int` | 否 | `2` | `app/core/fast_telethon/upload_engine.py` | 并发上传 TCP 通道数（推荐默认 2，兼顾吞吐与风控） |
| `UPLOAD_IN_FLIGHT_PER_CONNECTION` | `int` | 否 | `2` | `app/core/fast_telethon/upload_engine.py` | 单连接在途请求数（Pipelining 深度，推荐 2，范围 1~4） |
| `GRACEFUL_STOP_TIMEOUT` | `float` | 否 | `10.0` | `app/core/scheduler.py` | 传输通道优雅停止超时（秒） |
| `MAX_FILE_SIZE_MB` | `int` | 否 | `2000` | `app/config.py` | 普通 Userbot 账号单文件上传门限（变量名沿用 MB 向后兼容，底层实为 MiB 计算 `* 1024 * 1024`：4,000 分块 × 512 KiB = 恰好 2000 MiB (1.95 GiB / 2097.15 MB = 2,097,152,000 字节)） |
| `PREMIUM_MAX_FILE_SIZE_MB` | `int` | 否 | `4000` | `app/config.py` | Telegram Premium 账号单文件上传硬顶（变量名沿用 MB 向后兼容，底层实为 MiB 计算 `* 1024 * 1024`：8,000 分块 × 512 KiB = 恰好 4000 MiB (3.91 GiB / 4194.30 MB = 4,194,304,000 字节)） |
| `USERBOT_UPLOAD_THRESHOLD` | `int` | 否 | `30` | `app/core/pipeline/pipeline.py` | **分流阈值（MB）**：小文件走 Bot 池轮询，超过此体积自动切换 Userbot |
| `AUTO_RESUME_TASKS_ON_STARTUP` | `bool` | 否 | `false` | `app/core/scheduler.py` | 服务重启时是否自动恢复执行遗留任务（默认安全暂停） |
| `SPLIT_STRATEGY` | `str` | 否 | `vsse_with_fallback` | `app/config.py` | 超限分卷策略：`fmp4_universal`（全能 fMP4 保底）/ `vsse_with_fallback`（纯 Python VSSE v2 极速主通道，缺省）/ `raw`（裸硬切）；与运行时设置键 `pikpak_default_split_strategy` 缺省一致 |
| `AUTO_REMUX_MPEGTS_TO_MP4` | `bool` | 否 | `true` | `app/config.py` | 发布 `.ts/.m2ts/.mts` 视频前自动零落盘重封装为 MP4，避免 Telegram 剥离视频属性导致无法流式播放；与设置中心动态项 `auto_remux_mpegts_to_mp4` 缺省一致 |
| `PLACEHOLDER_ASSET_PATH` | `str` | 否 | `app/assets/placeholder_poster.jpg` | `app/core/pipeline/engines.py` | 占位卡暗底静态海报路径（16:9 JPEG $\le 40$KB） |

---

## 4. 多 Userbot 与静默中转群借壳加速 (Multi-Client & Transit)

| 环境变量名 | 类型 | 必填 | 默认值 | 作用位置 / 对应文件 | 说明 |
| :--- | :---: | :---: | :--- | :--- | :--- |
| `ENABLE_MULTI_USERBOT_DOWNLOAD` | `bool` | 否 | `true` | `app/services/downloader_service.py` | 是否组装多客户端（主账号 + 就绪 Bot 池）联合并发下载受限媒体 |
| `USERBOT_ACCESS_CACHE_TTL` | `float` | 否 | `60.0` | `app/core/client_manager.py` | 私有频道账号可达性探针结果缓存时间（秒） |
| `ENABLE_TRANSIT_ACCELERATION` | `bool` | 否 | `true` | `app/services/transit_bridge_service.py` | 静默中转群借壳加速总开关 |
| `TRANSIT_CHAT_ID` | `str` | 否 | `""` | `app/services/transit_bridge_service.py` | 中转群组/频道 ID（格式 `-100XXXXXXXXXX`）。留空则不开启中转借壳加速 |
| `TRANSIT_MIN_FILE_SIZE_MB` | `int` | 否 | `20` | `app/services/transit_bridge_service.py` | 触发借壳加速的最小文件体积阈值（MB） |

---

## 5. PikPak 云端流式发布与容灾 (PikPak Cloud Streaming)

| 环境变量名 | 类型 | 必填 | 默认值 | 作用位置 / 对应文件 | 说明 |
| :--- | :---: | :---: | :--- | :--- | :--- |
| `PIKPAK_TOKEN` | `str` | 否 | `None` | `app/services/pikpak_service.py` | PikPak Personal Access Token。**最高优先级**，仅从环境变量读取，绝不落库或写入日志 |
| `PIKPAK_DIR` | `str` | 否 | `/app/data/.pikpak` | `app/services/pikpak_service.py` | PikPak CLI 状态与凭证目录（Docker 必须挂载至持久卷） |
| `PIKPAK_META_DIR` | `str` | 否 | `data/upload_meta` | `app/core/stream_chunk_provider.py` | 流式 Provider 断点元数据沙箱根目录 |
| `PIKPAK_NO_UPDATE_NOTIFIER` | `int` | 否 | `1` | `app/services/pikpak_service.py` | 禁用 PikPak CLI 启动时的版本更新检查提示 |
| `PIKPAK_NO_LOG` | `int` | 否 | `1` | `app/services/pikpak_service.py` | 禁用 PikPak CLI 冗余调试日志文件输出 |
| `PIKPAK_CLI_BIN` | `str` | 否 | `pikpak` | `app/services/pikpak_service.py` | PikPak CLI 可执行二进制文件路径或命令名 |
| `PIKPAK_STREAM_PREFETCH_MB` | `int` | 否 | `32` | `app/config.py` | 保留配置。当前传输引擎尚未读取此值，调整它不会改变预读窗口。 |
| `PIKPAK_ENABLE_RING_BUFFER` | `bool` | 否 | `true` | `app/core/fast_telethon/prefetch.py`、`app/core/pipeline/engines/pikpak/fmp4.py` | 开启时，Provider 上传（PikPak 单发/`raw`/VSSE）的环形缓存和 fMP4 代理页池分别采用下方的生效预算。关闭时，Provider 停用环形缓存，每个分页代理仍保留 `8 MiB` 页池 |
| `PIKPAK_RING_BUFFER_MB` | `int` | 否 | `50` | `app/core/fast_telethon/prefetch.py`、`app/core/pipeline/engines/pikpak/fmp4.py` | 每个 L1 缓存实例的预算（MiB）。启用环形缓存后，创建实例时优先读取设置中心的 `pikpak_ring_buffer_mb`（`10~1024` MiB），环境变量提供默认值。修改设置只影响新建实例，已创建实例的容量保持不变。Provider 上传路径（`SlidingWindowRingBuffer`）与 fMP4 分页代理路径（`LocalPagedRangeProxy` 共享页池，常规页 `2 MiB`，不超过 `32 MiB` 的源使用 `256 KiB` 页）各自分配。并发时将活跃实例的预算逐项相加。各实例预算相同时，按生效预算 ×（活跃环形缓存数 + 活跃代理页池数）估算，并另计约 `200~250 MiB` 基础 RSS；PikPak 新分卷默认使用代理，旧任务按原计划恢复。上传队列与在途数据另外计入峰值 |
| `PIKPAK_FMP4_SPLIT_FANOUT` | `int` | 否 | `3` | `app/core/pipeline/engines/pikpak/volume_publish.py` | 队列 fMP4 新计划主卷首次切分份数（`#105` 方案 A 默认启用为 `3`）。允许 `0`、`2`、`3`、`4`，其他值启动时报错；显式设为 `0` 并重启可回退为原 v1 二分布局（仅影响新计划，已保存计划按原布局恢复）。 |
| `PIKPAK_FMP4_SIZING` | `str` | 否 | `observe` | `app/config.py`、`app/core/pipeline/engines/pikpak/volume_publish.py` | 队列 fMP4 卷数预测（`#105` 维持默认 `observe` 仅观测）。`off` 关闭预测，`observe` 只记录建议，`apply` 仅建议用于受控长时慢流验证；其他值启动时报错。仅在新建计划时同时配置 `apply` 与 `PIKPAK_FMP4_SPLIT_FANOUT=2/3/4` 生效，保存的扇出值作为预测上限及强制重切默认份数。 |
| `PIKPAK_FMP4_CONTINUOUS` | `bool` | 否 | `true` | `app/config.py`、`app/core/fmp4_continuous.py` | 分页代理下无音轨闭合 GOP H.264 TS 连续顺读分卷（`#105` 方案 A 默认启用为 `true`，需搭配 `PIKPAK_FMP4_SPLIT_FANOUT=2/3/4`）。含音轨 TS、MP4/MKV 等不匹配布局自动沿用原逐卷路径；设为 `false` 并重启可即时回退为逐卷模式，已保存计划按原范围与校验规则恢复。 |
| `PIKPAK_FMP4_STAGING` | `bool` | 否 | `false` | `app/config.py`、`app/core/private_stage.py` | 显式可选能力（`#105` 维持默认关闭，禁止默认启用；额外消息对暂存频道所有成员可见）。启用时必须同时配置 `PIKPAK_FMP4_STAGE_SENDER` 和 `PIKPAK_FMP4_STAGE_CHANNEL`，缺失或格式错误会阻止启动。停用后立即停止新建暂存，存量记录仍可经 `/api/tasks/staging/records` 与 `/api/tasks/staging/review` 核对、刷新及独立回收。 |
| `PIKPAK_FMP4_STAGE_SENDER` | `str` | 启用暂存时 | `""` | `app/config.py`、`app/core/private_stage.py` | 实际发送账号的 Telegram 用户 ID（正整数）。账号不匹配时按原流程交付，跳过新建暂存 |
| `PIKPAK_FMP4_STAGE_CHANNEL` | `str` | 启用暂存时 | `""` | `app/config.py`、`app/core/private_stage.py` | 专用私有广播频道 ID（`-100` 后接 10 位数字）。不得使用发布目标、中转群或收藏夹。与发布目标相同时跳过新建暂存 |
| `PIKPAK_FMP4_EARLY_CLOSE` | `str` | 否 | `off` | `app/config.py`、`app/core/pipeline/engines/pikpak/volume_publish.py` | 队列 fMP4 安全提前收卷（`#105` 维持默认 `off`）。仅接受 `off`、`observe`（只记候选）、`apply`（受控实验）；新建时同时开启 `PIKPAK_FMP4_SPLIT_FANOUT=2/3/4` 才生效，独立于卷数预测。关闭后继续验证已保存边界。 |
| `PIKPAK_FMP4_REUSE_INPUT` | `bool` | 否 | `false` | `app/core/pipeline/engines/pikpak/volume_input.py` | 实验性开关（`#102`/`#105` 维持默认关闭）。开启后普通恢复可在预算内用已确认的原大文件输入再次组装一次；关闭时仍保留待处理记录，允许按卷转为缺卷。 |
| `PIKPAK_FMP4_PREFIX_REPAIR` | `bool` | 否 | `false` | `app/core/pipeline/engines/pikpak/fmp4.py` | 实验性开关（`#102`/`#105` 维持默认关闭）。开启后队列 fMP4 上传最多缓存前 8 块（每个活动上传最多 4 MiB），仅在缺块命中缓存且未临近过期时补发一次；未开启时不缓存。 |
| `PIKPAK_UPLOAD_CONCURRENCY` | `int` | 否 | `2` | `app/core/pipeline/engines.py` | PikPak 发布默认并发连接数（稳健档：2） |
| `PIKPAK_UPLOAD_IN_FLIGHT` | `int` | 否 | `1` | `app/core/pipeline/engines.py` | PikPak 单连接在途未确认分块数（稳健档：1） |
| `PIKPAK_PREFETCH_CONCURRENCY` | `int` | 否 | `3` | `app/core/pipeline/engines.py` | HTTP Range 预拉取并发协程数 |
| `PIKPAK_PROXY_URL` | `str` | 否 | `None` | `app/services/pikpak_service.py`、`app/core/cdn_transport.py` | PikPak CLI 和控制面 CDN 探测的可选 HTTP/SOCKS5 代理地址。启用代理时跳过远程封面图片下载，发布可继续。发布时的原样上传和 MPEG-TS 整文件重封装均直连 CDN 读取媒体，并忽略环境代理。 |

---

## 6. 数据库与持久化治理 (Database & Storage)

| 环境变量名 | 类型 | 必填 | 默认值 | 作用位置 / 对应文件 | 说明 |
| :--- | :---: | :---: | :--- | :--- | :--- |
| `WAL_CHECKPOINT_INTERVAL_SECONDS` | `float` | 否 | `300.0` | `app/db/database.py` | SQLite WAL 定时主动检查点执行周期（秒，默认 5 分钟） |
| `WAL_SIZE_WARNING_THRESHOLD_BYTES` | `int` | 否 | `52428800` | `app/db/database.py` | WAL 文件积压大小告警阈值（字节，50 × 1024 × 1024 字节），超出门限记录 WARNING 日志 |
| `TASK_LOGS_RETENTION_PER_TASK` | `int` | 否 | `5000` | `app/config.py` / `app/main.py` | 启动期任务日志修剪上限（每个任务最多保留最新 N 条日志，防止长周期任务日志无限膨胀） |

---

## 7. 已知历史配置差异与避坑指南 (Known Gotchas)

1. **`USERBOT_UPLOAD_THRESHOLD` 单位历史陷阱**：
   早期版本中该环境变量在个别说明中曾被误标为字节单位。**当前版本统一定义为兆字节（MB）**。例如 `USERBOT_UPLOAD_THRESHOLD=30` 代表 30MB。
2. **设置中心动态值 vs 环境变量优先级**：
   - 系统首次初始化建库时，环境变量的值会作为 `settings` 动态配置表的初始种子值（Seed）   - 在控制台「系统设置」中修改的动态配置项具有最高优先级，修改后直接持久化至数据库，不再受 `.env` 环境变量覆盖。
3. **`SECRET_KEY` 与 2FA 会话失效**：
   若未配置 `SECRET_KEY`，系统使用 `DATA_DIR/.web_2fa_secret` 中的持久化密钥。轮换 `API_KEY` 后，已签发的 Web 2FA JWT 仍在原 24 小时有效期内有效。轮换显式签名密钥，或更换或删除持久化密钥文件使服务改用新密钥后，旧 JWT 将无法通过验签，需重新完成 2FA。
4. **`PIKPAK_RING_BUFFER_MB` 与容器内存限额（`mem_limit`）联合规划**：
   应用在容器内不对宿主机或 cgroup 内存配额做隐式硬编码假设。VSSE / Provider 上传（`SlidingWindowRingBuffer`）与 PikPak fMP4 分卷代理（`LocalPagedRangeProxy` 共享页池，常规页 `2 MiB`，不超过 `32 MiB` 的源使用 `256 KiB` 页）均按生效的 `pikpak_ring_buffer_mb` 逐实例独立分配 L1 缓存（叠加在 Python / FFmpeg 约 `200~250 MiB` 基础 RSS 之上）。在 `1024 MiB`（`1 GiB`）等紧凑容器限额且并发任务数 $\ge 2$ 的场景下，请优先在控制台「系统设置」将 `pikpak_ring_buffer_mb` 下调至 `16~32`（按第 2 条优先级规则，`.env` 中的 `PIKPAK_RING_BUFFER_MB` 仅在首次建库时作为种子生效，已有部署改 `.env` 不会覆盖库内值；而在 `.env` 中设 `PIKPAK_ENABLE_RING_BUFFER=false` 可在重建容器后直接生效）并控制并发，避免触发 OOM Kill（详见 [生产部署指南](DEPLOYMENT.md) §1.3）。

## 独立测试配置

以下仅列 [测试模板](../../tests/e2e_live/.env.example)。开关 E2E_LIVE、E2E_UI 只能由进程显式提供。取证模块随业务打包，默认关闭，启用后磁盘开销约三倍源大小。详见 [测试指南](../testing/E2E_GUIDE.md)。

| 环境变量名 | 类型 | 必填 | 默认值 | 作用位置 / 对应文件 | 说明 |
| :--- | :---: | :---: | :--- | :--- | :--- |
| `TEST_CHANNEL_LINK` | `str` | 否 | `""` | `tests/e2e_live/` | 专用频道的 -100 数字 ID 或私密频道链接 |
| `TEST_SAMPLE_FOLDER` | `str` | 否 | `""` | `tests/e2e_live/` | 本地样本目录 |
| `E2E_CAPTURE_MODE` | `bool` | 否 | `false` | `app/config.py` 与 `tests/e2e_live/` | 业务捕获默认关闭。测试启动器仅在显式启用时向子进程传入开关 |
| `E2E_CAPTURE_DIR` | `str` | 否 | `data/e2e_capture` | `app/config.py` 与 `app/core/e2e_capture.py` | 仅未设置 TG_RUNTIME_DIR 时可用进程环境覆盖，默认使用 DATA_DIR/e2e_capture。设置 TG_RUNTIME_DIR 后固定使用其 e2e_capture 子目录，忽略此覆盖值 |
| `E2E_TG_API_ID` | `str` | 否 | `""` | `tests/e2e_live/` | 专用 API ID |
| `E2E_TG_API_HASH` | `str` | 否 | `""` | `tests/e2e_live/` | 专用 API Hash |
| `E2E_TG_BOT_TOKENS` | `str` | 否 | `""` | `tests/e2e_live/` | 专用 Bot 池 |
| `E2E_TG_DEFAULT_PHONE` | `str` | 否 | `""` | `tests/e2e_live/` | 专用绑定号码 |
| `E2E_PIKPAK_TOKEN` | `str` | 否 | `""` | `tests/e2e_live/` | 专用源凭据 |
| `E2E_SENDER` | `str` | 否 | `""` | `tests/e2e_live/` | 专用发送者的 Telegram 用户数字 ID，须与启动后的默认账号一致 |
| `E2E_STAGE_CHANNEL` | `str` | 否 | `""` | `tests/e2e_live/` | 独立暂存频道 |
| `E2E_SCENARIO` | `str` | 否 | `""` | `tests/e2e_live/` | recovery / staging / volumes / batch |
| `E2E_MAX_BYTES` | `int` | 否 | `0` | `tests/e2e_live/` | 单轮字节预算 |
| `E2E_MAX_SECONDS` | `int` | 否 | `0` | `tests/e2e_live/` | 单轮时间预算 |
| `E2E_MAX_MESSAGES` | `int` | 否 | `0` | `tests/e2e_live/` | 单轮消息预算 |
| `E2E_MAX_EDITS` | `int` | 否 | `0` | `tests/e2e_live/` | 验收单轮编辑请求上限 |
| `E2E_SERVICE_ARM_BYTES` | `int` | 否 | `0` | `tests/e2e_live/` | 验收每组未注入源码服务预留字节数，0 禁止提交 |
| `E2E_EVIDENCE_DIR` | `str` | 否 | `""` | `tests/e2e_live/` | 私有证据目录 |
| `E2E_INJECTION` | `str` | 否 | `none` | `tests/e2e_live/` | 模拟注入点 |
| `E2E_LIVE_TARGET_CHAT` | `str` | 否 | `""` | `tests/e2e_live/` | 发布目标 |
| `E2E_LIVE_SAMPLE_DIR` | `str` | 否 | `""` | `tests/e2e_live/` | 样本目录 |
| `E2E_LIVE_PIKPAK_REMOTE_DIR` | `str` | 否 | `""` | `tests/e2e_live/` | 远端样本目录 |
| `E2E_LIVE_FORWARD_TARGET` | `str` | 否 | `""` | `tests/e2e_live/` | 转发目标 |
| `E2E_LIVE_LOCAL_SAMPLES` | `str` | 否 | `""` | `tests/e2e_live/` | 合成样本根 |
| `E2E_LIVE_DATA_DIR` | `str` | 否 | `""` | `tests/e2e_live/` | 独立数据目录 |
| `E2E_LIVE_KEEP_SCRATCH` | `bool` | 否 | `false` | `tests/e2e_live/` | 保留现场 |
| `E2E_LIVE_KEEP_MSGS` | `bool` | 否 | `false` | `tests/e2e_live/` | 保留消息 |
| `E2E_LIVE_CAPTURE` | `bool` | 否 | `false` | `tests/e2e_live/` | 启用捕获 |
| `E2E_LIVE_MAX_FILE_SIZE_MB` | `int` | 否 | `64` | `tests/e2e_live/` | 普通阈值 MiB |
| `E2E_LIVE_PREMIUM_MAX_FILE_SIZE_MB` | `int` | 否 | `128` | `tests/e2e_live/` | Premium 阈值 MiB |
| `E2E_LIVE_HOST` | `str` | 否 | `127.0.0.1` | `tests/e2e_live/` | 回环地址 |
| `E2E_LIVE_BASE_URL` | `str` | 否 | `""` | `tests/e2e_live/` | 外部后端 |
| `E2E_UI_TARGET_CHAT` | `str` | 否 | `""` | `tests/e2e_live/` | UI 目标 |
| `E2E_UI_BACKEND_URL` | `str` | 否 | `""` | `tests/e2e_live/` | UI 后端 |
| `E2E_UI_BASE_URL` | `str` | 否 | `""` | `tests/e2e_live/` | UI 前端 |
| `E2E_UI_HEADLESS` | `bool` | 否 | `true` | `tests/e2e_live/` | 无头浏览器 |
