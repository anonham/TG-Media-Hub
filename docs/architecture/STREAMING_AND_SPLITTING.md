# 🎬 零落地流媒体中继与可播分卷切片引擎 (Zero-Disk Streaming & Playable Splitting)

本文档面向流媒体架构师、音视频工程师及核心开发者，系统阐述 TG-Media-Hub 的两大核心流媒体技术支柱：**PikPak 云端直链免落盘流式中继** 与 **超限大文件双轨可播分卷切片引擎（`vsse_with_fallback` + `fmp4_universal`）**。

> 💡 **架构上下文与流水线衔接**：流式切片引擎由发布流水线的阶段 4（传输核心循环）动态驱动。关于发布任务的生命周期、四正交策略装配与全链路时序，请参阅 [统一发布流水线架构 (PUBLISH_PIPELINE.md)](PUBLISH_PIPELINE.md)。

---

## 1. PikPak 云端零落地流式中继架构 (Zero-Disk Cloud Streaming)

### 1.1 设计背景与零落盘内存流管线
在低配 VPS（如 2C2G + 机械硬盘 + 空闲内存 $< 600\text{MB}$）上，传统的“先全量下载至磁盘再上传”方案会导致机械盘 I/O Wait 飙升至 80%+（锁死 SQLite）且磁盘容量迅速耗尽；若写入 `/dev/shm` 内存盘则会直接触发内核 OOM-Killer。

为此，系统实现了 **媒体字节零落盘（Zero-Disk Storage）内存流式中继架构**，遵循四条工程目标：**生产模式媒体主体零落盘、按通道独立核算有界内存预算、视频零重编码（`-c:v copy`）、分卷产物可播且可拖动**（关键帧对齐条件与降级边界见 §5）：

```mermaid
flowchart LR
    PikPak["PikPak 远端云盘 (CDN)"]
    subgraph Hub["TG-Media-Hub 内存流式中继引擎"]
        RangePrefetch["HTTP Range 预拉取队列 (AdaptivePrefetchQueue)"]
        RingBuffer["L1 容灾环形内存缓存 (SlidingWindowRingBuffer)"]
        StreamAdapter["流式块供给器 (PikPakStreamChunkProvider)"]
        StreamAdapter --> RingBuffer --> RangePrefetch
    end
    TG["Telegram 服务器 (MTProto)"]

    PikPak -->|HTTP Range 206 流| StreamAdapter
    RangePrefetch -->|MTProto saveBigFilePart| TG
```

- **自适应 Range 预取与 L1 内存缓存预算复用 (`SlidingWindowRingBuffer` / `LocalPagedRangeProxy`)**：
  - `SlidingWindowRingBuffer` 用于经 `upload_file_parallel` 传入 `BaseChunkProvider` 的上传路径（**PikPak 单文件直传、`raw` 分卷与 `VSSE` 虚拟分卷**），由 `app/core/fast_telethon/prefetch.py` 在每次分块上传调用时独立创建并在 `release_resources()` 中清空。PikPak fMP4 分卷复用同一配置，独立分配共享页池。
  - 开关为 `PIKPAK_ENABLE_RING_BUFFER`（默认 `true`），容量预算环境变量为 `PIKPAK_RING_BUFFER_MB`（默认 `50`，按 MiB 计费即 `50 × 1024 × 1024` 字节），运行时可经设置中心动态项 `pikpak_ring_buffer_mb` 覆盖（允许范围 `10 ~ 1024` MiB）；开启时按生效预算 ×（活跃环形缓存数 + 活跃代理页池数）估算，关闭时按 8 MiB × 活跃代理页池数估算，缓存占用叠加在 Python / FFmpeg 基础 RSS（约 `200 ~ 250 MiB`）之上，需与外部容器内存限额配套规划（代码不对外部 cgroup 限额做隐式假设）；
  - 配合 `AdaptivePrefetchQueue`（Provider 路径 `24 ~ 48` 块 × 512 KiB = `12 ~ 24 MiB`，与环形窗口命中同一批 `bytes` 对象时共享引用；关闭环形缓存后仍保留预读队列与保序窗口 `min(16, max(8, prefetch_concurrency * 2))` × 512 KiB = `4 ~ 8 MiB`）实现自然反压，避免无界堆积；注：`PIKPAK_STREAM_PREFETCH_MB`（默认 `32`）当前为保留配置项，传输引擎尚未消费；
- **单任务内存预算独立核算（PikPak 环形缓存 vs fMP4 有界队列）**：由于两条上传路径互不共享缓冲结构，描述单任务内存时必须分别核算，不可将 fMP4 队列预算误当作全局单任务上限：

| 内存组件 | 适用通道 | 对应配置与默认值 | 单次上传内存核算（Python 侧） |
| :--- | :--- | :--- | :--- |
| **L1 容灾环形缓存** (`SlidingWindowRingBuffer`) | PikPak 单发 / `raw` 分卷 / **VSSE 分卷** | `PIKPAK_ENABLE_RING_BUFFER=true`；`PIKPAK_RING_BUFFER_MB=50`（动态项 `pikpak_ring_buffer_mb`，`10~1024`） | 默认上限 **`50 MiB`** / 活跃上传（设 `PIKPAK_ENABLE_RING_BUFFER=false` 时为 `0`）；与预读队列处于同一窗口内时共享 `bytes` 引用 |
| **Provider 预读与保序缓冲** (`AdaptivePrefetchQueue` + `reorder_buffer`) | PikPak 单发 / `raw` 分卷 / **VSSE 分卷** | `PIKPAK_PREFETCH_CONCURRENCY=3`（> 2000 MiB 超大文件封顶 `2`） | `prefetch_queue` `24~48` 块（`12~24 MiB`）+ `reorder_buffer` `8~16` 块（`4~8 MiB`）；仅仍在 L1 窗口内的同一分块共享 `bytes` 引用；`10 MiB` 环形缓存最多容纳 20 个完整块（每块 `512 KiB`），淘汰后预读或保序缓冲仍可持有分块。环形缓存、预读及保序缓冲的预算之和只覆盖这三项，并非整次上传内存的保守估算。低内存部署还应计入在途上传任务及 `FloodWait` 后 `retry_queue` 保留的分块净荷（该队列未配置容量上限），同一 `bytes` 对象只计一次 |
| **fMP4 有界上传队列** (`ZeroDiskFmp4StreamUploader.chunk_queue`) | **`fmp4_universal` 分卷** / MPEG-TS 重封装 | 类默认 `queue_size=12`；引擎按 `max(12, workers * in_flight * 2)` 计算（默认 `2 × 1` → `12`，上限 `8 × 4` → `64`） | 上传器本身不分配 `SlidingWindowRingBuffer`，源端代理页池单独核算；默认 `12 × 512 KiB = 6 MiB`（最高并发档 `64 × 512 KiB = 32 MiB`），另加 `part_0_buffer`（`512 KiB`）、`pending_chunk`（`512 KiB`）、在途分块与 `fragments_meta`（2 小时 @ 2s 分片约 `150 KiB`）；FFmpeg 子进程内存另计（全局并发信号量 `<= 2`） |
| **分页代理 / 侧车缓冲** (`LocalPagedRangeProxy` / `SidecarAudioBundle`) | PikPak 新 fMP4 分卷、VSSE Tier 2 旁路音频 | 无 `audio_spans` 时：`video`/`audio`/`main` 共享统一 `2 MiB` 分页池，容量复用 `PIKPAK_RING_BUFFER_MB`（默认 `50 MiB` = `常规 25 × 2 MiB` 页；`PIKPAK_ENABLE_RING_BUFFER=false` 时退回 `8 MiB`）及最多 4 页的顺序预读窗口；`moov` 抓取上限 `32 MiB`；Tier 2 音频 span 最多 `32` 条、单条最多 `2 MiB`（区间外紧凑块 `128 KiB`） | L0 钉死元数据（头 `128 KiB` + `moov` `<= 32 MiB`）+ 统一共享 L1 分页缓存（默认上限 **`50 MiB`**，跨通道共享不翻倍；关闭环形缓存时为 **`8 MiB`**），Tier 2 另计音频 span 缓存（最多 `32 × 2 MiB`）及常驻内存的 AAC 侧车净荷（2 小时非 AAC 音轨按 `128 kb/s` 转码约 `110 MiB`；直接复制 AAC 时取决于源音轨码率）。提取时整份临时 MP4 的 `file_bytes` 与切片复制出的 `aac_payload` 短暂共存，此例两份 Python 缓冲合计约 `220 MiB`；临时文件若在 `/dev/shm`，还须计入其内存占用，三者合计约 `330 MiB`（未计 MP4 容器、解析与其他运行开销，非硬上限）。临时文件在 `finally` 中尝试删除。随后合成分卷头时，`_synthesize_all_volume_headers` 同时持有原始 `aac_payload`、当前音频切片和已合成分卷头内的音频副本。此例若分成两个等大的音频切片，第二个分卷头生成时约为 `110 + 55 + 110 = 275 MiB`（仅计音频字节）。提取和合成是不同阶段，容量规划应按两阶段中较高的峰值并另计开销；即使临时文件在磁盘上，也不能用提取阶段的 `220 MiB` 作为整体预算 |

- **CDN 直链 JIT 动态续约与双时钟 TTL**：在每个大文件或独立分卷开始前动态向 PikPak 索取最新直链；传输中若遇 403 / 410 / 网络瞬断，自动触发原地索链刷新（最多重试 3 次）并从断点字节继续 Range 请求；结合 `monotonic` 单调时钟与绝对时间防止系统时钟漂移误判过期。

### 1.2 PikPak 鉴权三态状态机 (`GET /api/pikpak/auth/status`)

凭据与运行状态在 `app/services/pikpak_service.py` 与 `PikPakAuthStatusResponse` 中被建模为小写三态状态机（接口恒返回 HTTP 200）：

```mermaid
stateDiagram-v2
    [*] --> not_bound: 未登录或会话已失效 (logged_in=false)
    not_bound --> logged_in: OAuth2 设备码授权成功或注入有效 PIKPAK_TOKEN
    logged_in --> unreachable: CLI 二进制缺失、超时或网络异常触发熔断冷却
    not_bound --> unreachable: 认证失败但探针判定为网络/CLI 瞬态异常
    unreachable --> logged_in: 熔断冷却到期且探活恢复正常
    logged_in --> not_bound: 凭据被服务端撤销或过期失效
```

- **`"not_bound"`**：尚未完成 OAuth2 设备码登录且未配置 `PIKPAK_TOKEN`，前端展示设备码绑定卡片；
- **`"logged_in"`**：凭据有效且探活通过，返回账号名、VIP 等级与空间统计，可执行浏览（`/api/pikpak/files/list`）、预检（`/api/pikpak/inspect`）与发布（`/api/pikpak/publish`）；
- **`"unreachable"`**：检测到 `pikpak` CLI 缺失、网络瞬断或超时进入熔断冷却，避免将网络抖动误判为“未绑定”。

### 1.3 远程目录树结构化归档 (`dir_tree`) 与零落盘自适应抽帧
- **结构化保留式归档 (`PikPakStructuredArchiveStrategy`)**：目录树映射 `{folder_id: "电视剧/第一季"}` 相对路径由前端子树选择时构建并随载荷提供（API 载荷仅收叶子文件快照，目录条目 422 拒绝）；发布完成后在网盘 `[已发布归档]` 下自动递归创建镜像目录并批量原子移动，若目标创建异常则优雅降级为平铺移入归档根目录；
- PikPak 视频先用已提供的封面字节或列表中的 `thumbnail_link`。封面缺失或无效时，执行一次 `get <file_id> --raw` 补查，仍不可用则复用上传或预检直链，用 FFmpeg 通过 HTTP Range 抽帧。Raw 路径先上传首卷，发送前取封面，可复用上传期间刷新过的直链。PikPak 封面处理的默认总预算为 28 秒，包含排队等待，远程 FFmpeg 阶段最多使用剩余预算中的 24 秒。本地视频由 FFmpeg 直接读取文件，默认总预算同为 28 秒。网络请求和抽帧均限制跨任务并发。
- 抽帧时间按视频时长选择，短片的时间点限制在片长内。较深的主时间点会为片头回退预留时间，遇到近黑帧时可尝试另一个时间点。FFmpeg 按显示方向等比缩放，封面输出为宽高均不超过 320 像素、大小低于 200 kB 的 JPEG。拿到有效封面时，发送或占位回填可附带 `thumb`。没有可用封面时省略该参数，由 Telegram 决定是否生成预览。回填失败后转为单发时可以复用该条目的封面字节。

---

## 2. 超限大文件双轨分层流式切片架构 (`SPLIT_STRATEGY`)

### 2.1 平台分块硬顶与双轨路由决策
Telegram MTProto 协议对单文件分块数存在硬性上限：
- **普通 Userbot 账号**：最多 4,000 块 × 512 KiB = **`2000 MiB (1.95 GiB)`**（2,097,152,000 字节）；
- **Telegram Premium 账号**：最多 8,000 块 × 512 KiB = **`4000 MiB (3.91 GiB)`**（4,194,304,000 字节）；
- **安全分卷阈值 (`derive_split_threshold`)**：预留 2.5% 容器头安全余量，普通号超过 **1,950 MiB**、Premium 超过 **3,900 MiB** 即触发流式可播切片。

系统采用 **“主通道 `vsse_with_fallback` 极速零拷贝 + 全能保底通道 `fmp4_universal` 兜底”** 的双轨架构（严禁静默降级为不可播放的 `raw` 硬切分卷）：

```mermaid
flowchart TD
    Source["PikPak 远端文件 (HTTP Range 探测)"] --> Prober["元数据探测 (MIME / 容器头 / 音视频编码)"]
    Prober --> Decision{"格式与音频编码匹配?"}

    Decision -->|"标准单 mdat MP4/MOV (Tier 1 AAC / Tier 2 旁路音轨)"| VSSE["主通道：虚拟流式 MP4 重构引擎 (VSSE v2)"]
    Decision -->|"非标 MP4 / MKV 封装 / 需重封装"| FMP4["全能通道：零磁盘 fMP4 全局 sidx 管道"]

    VSSE -->|遇到非标语法抛异常 / 自动降级| FMP4

    subgraph VSSE_Details["VSSE v2 纯 Python 引擎"]
        V1["Tier 1 无 FFmpeg 视频转码 (Python 索引重组)"]
        V2["元数据内存随样本表缩放 (上传侧另计 RingBuffer)"]
        V3["Tier 1 媒体落盘: 0 Byte"]
    end

    subgraph FMP4_Details["fMP4 全能管道"]
        F1["FFmpeg pipe:1 管道直通"]
        F2["独立有界队列 (默认 12 块 = 6 MiB，上限 64 块 = 32 MiB)"]
        F3["MTProto 乱序上传 + 尾块前瞻保护"]
    end

    VSSE -.-> VSSE_Details
    FMP4 -.-> FMP4_Details
```

---

## 3. 主通道：虚拟流式 MP4 重构引擎 (`VSSE v2`)

针对标准 MP4 / MOV 容器，`app/core/vsse_provider.py` 与 `app/core/iso_bmff/` 提供纯 Python 的内存样本表解析与虚拟包络重构（Tier 1 无需启动 FFmpeg 进程，避免视频/音频重编码）：

1. **按样本表规模线性缩放的紧凑内存模型与 CPU 开销**：
   - `app/core/iso_bmff/box_parser.py` 使用紧凑原生数组降低每个样本的对象头开销：变长 `stsz` 使用 `array.array('I')`（4 B/样本），等长 `stsz` 使用 O(1) `UniformStszTable`（对象仅 `48 B`）；`stco`/`co64` 使用 `array.array('Q')`（8 B/chunk）；`stss` 使用 `array.array('I')`（4 B/关键帧）；`stts`/`ctts` 使用紧凑数组 `CompactSttsTable` / `CompactCttsTable`（8 B/条）；
   - **重要边界**：VSSE 并非“0% CPU”或“固定 `< 15 MB` 绝对上限”。`parse_moov`、`plan_vsse_volumes` 与 `synthesize_faststart_envelope_header` 在 Python 线程中执行盒树解析、二分规划与 `moov` 序列化，会消耗单核 Python CPU，且元数据解析与信封头合成的内存随输入 `moov` 样本表/分块表规模与分卷数缩放（单次前置/后置 `moov` 抓取硬上限 `MAX_FRONT_MOOV_BYTES = 32 MiB`，后置阶梯 `4 -> 16 -> 32 MiB`）。此外，实际上传阶段经 `upload_file_parallel` 还会**独立分配** L1 环形缓存（默认 `PIKPAK_RING_BUFFER_MB = 50` MiB，见 §1.1）；Tier 2（`HYBRID_AUDIO_SIDECAR`）会额外启动 FFmpeg（`-vn`）转码旁路 AAC 音轨并常驻内存 `SidecarAudioBundle.aac_payload`（临时纯音频 MP4 优先写入 `/dev/shm`，解析后在 `finally` 中删除）；
2. **虚拟外包络切片 (`VirtualEnvelopeChunkProvider`)**：计算目标分卷对应的样本索引区间 $[i_{start}, i_{end}]$，提取物理区间外包络 $[O_{min}, O_{max}]$ 直接映射为 HTTP Range 请求；流式读取 512 KiB 分块本身为 O(1) 常数内存增量；
3. **标准 32 字节 `ftyp` 头与双层音画对齐（Tier 1 / Tier 2）**：
   - 合成头部严格对齐 32 字节 `ftyp` 盒与重写后的 `moov`（强制使用 64 位 `co64` 块偏移与 1-based `stss` 关键帧表）；
   - 提取源音轨预滚延迟（Priming Delay），通过 `moov.trak.edts.elst`（含 Empty Edit 与 Media Rate 精确补偿）消除跨卷切口处的音画偏差；
4. **盒跨度跳跃探测与熔断降级**：扫描顶层 Box 跨度时若发现多 `mdat`、`mvex` 碎片盒、无法定位 `moov` 或无合法关键帧切分点满足阈值，立即抛出 `IsoBmffError` / `UnsupportedMp4LayoutError`，流水线无缝回退至 `fmp4_universal` 通道（若已解析出 `moov` 则透传 `probed_metadata` 与 `pinned_regions` 复用）。

### 3.1 VSSE / ISO-BMFF 可复现微基准实测

下表数据来自仓库内两个独立基准脚本的实测结果，用于替代未经限定的“0% CPU / `< 15 MB`”固定声明：

- **复现命令**：
  ```bash
  uv run python scripts/benchmarks/bench_iso_bmff.py --iterations 20
  uv run python scripts/benchmarks/bench_vsse_pipeline.py --iterations 20
  ```
- **实测环境**：Python `3.12.9`（CPython 64-bit, MSC v.1942），Windows 11（`AMD64`），AMD Ryzen 9 7945HX（32 逻辑核心）。不同 CPU（如 2C2G VPS）上单核 Python 耗时将按硬件性能同比变化。
- **测量方法与口径**：
  - 在 `pytest` 覆盖率与 `xdist` 之外独立运行，且将内存采样与耗时计时**完全解耦**（先经 `gc.collect()` + `tracemalloc.start()` 单次暖态采样记录 Python 堆峰值 `peak`，关闭 `tracemalloc` 后再经 `warmup` + `iterations=20` 次 `time.perf_counter()` 采样记录墙钟耗时（包含可能的调度等待，不是线程 CPU 时间））；
  - **p95 统计口径**：两脚本均按离散序位索引计算 `p95_ms`（`bench_iso_bmff.py` 取 `int(n * 0.95) - 1`，`bench_vsse_pipeline.py` 取 `int(0.95 * (n - 1))`）。脚本默认 `iterations=5` 时该字段仅取排序后第 `4/5` 个样本，不构成严格 95 百分位；因此本表统一以 `--iterations 20` 复测，使两脚本均取排序后第 `19/20` 个样本（`ordered[18]`）作为离散 95 百分位；
  - 使用纯内存合成样本表与零拷贝模拟源（无网络 I/O 等待），**不包含**操作系统/C 扩展分配与上传阶段独立分配的 `SlidingWindowRingBuffer`（默认 `50 MiB`）；除 `vsse_peak_memory_100k_av` 在被测闭包内构造样本表外，其余用例测量的是给定预构造 `moov` / `Mp4Metadata` 时的解析、规划与合成增量。

| 基准脚本与用例 | 输入形态与样本表规模 | 墙钟耗时 `min / median / p95` (ms, `iter=20`) | `tracemalloc` 峰值 | 脚本参考门槛 |
| :--- | :--- | :---: | :---: | :--- |
| `bench_iso_bmff.py` :: `uniform_stsz_350m` | 合成 `moov`（`511 B`），单视频轨 `350,000,000` 个等长样本（`stsz.uniform_size=4`，走 `UniformStszTable`），`parse_moov`（warmup=3, iter=20） | `0.016 / 0.017 / 0.021` | `7.20 KiB`（表对象 `48 B`） | `< 1.0 ms`、`< 10 KiB` |
| `bench_iso_bmff.py` :: `compact_ctts_3h_60fps` | 合成 `moov`（`5,184,527 B` ≈ `4.94 MiB`），单视频轨 `648,000` 条 `ctts`（模拟 3 小时 60fps B 帧，等长 `stsz`），`parse_moov`（warmup=1, iter=20） | `5.398 / 5.509 / 5.645` | `13,137.74 KiB`（≈ `12.83 MiB`） | `< 100.0 ms`、`< 15 MiB` |
| `bench_vsse_pipeline.py` :: `vsse_ttfb_large_envelope` | 单视频轨 `60,000` 样本（`array('I')` `stsz`、2,000 chunk、`stss` 100 关键帧，阈值 `500 MiB` 规划 4 卷，首卷头 `85,239 B`），规划 + 首卷合成 + 首 512 KiB 读取（warmup=2, iter=20） | `5.050 / 5.121 / 5.340` | `1.006 MiB` | `< 100.0 ms`、`< 15.0 MiB` |
| `bench_vsse_pipeline.py` :: `vsse_ttfb_av_bframes` | 音视频双轨各 `60,000` 样本（含 `60,000` 条视频 `CttsEntry`、每轨 2,000 chunk、100 关键帧，阈值 `500 MiB` 规划 4 卷，首卷头 `328,564 B`），规划 + 首卷合成 + 首块读取（warmup=2, iter=20） | `23.178 / 23.498 / 24.576` | `2.073 MiB` | `< 100.0 ms`、`< 15.0 MiB` |
| `bench_vsse_pipeline.py` :: `vsse_ttfb_multi_volume` | 单视频轨 `30,000` 样本（1,000 chunk、100 关键帧，阈值 `200 MiB` 规划 4 卷），全 4 卷规划 + 逐卷合成 + 逐卷首块读取（warmup=2, iter=20） | `7.419 / 7.514 / 7.651` | `1.506 MiB` | 总 `< 100.0 ms`、单卷 `< 50.0 ms`、`< 15.0 MiB` |
| `bench_vsse_pipeline.py` :: `vsse_peak_memory_100k_av` | 音视频双轨各 `100,000` 样本（`array('I')` `stsz`、每轨 3,334 chunk、167 关键帧，阈值 `500 MiB` 规划 6 卷），全生命周期（含轨道构造 + 规划 + 全 6 卷合成 + 每卷 3×512 KiB 读取，warmup=2, iter=20） | `61.157 / 75.054 / 90.143` | `2.228 MiB` | `< 1000.0 ms`、`< 15.0 MiB` |
| `bench_vsse_pipeline.py` :: `vsse_streaming_50mib_o1` | `VirtualEnvelopeChunkProvider` 顺序读取 `50 MiB`（100 × 512 KiB）模拟流（warmup=2, iter=20） | `0.579 / 0.588 / 0.655` | `1.001 MiB` | `< 5.0 MiB` |
| `bench_vsse_pipeline.py` :: `vsse_circuit_breaker_corrupt_moov` | 损坏 `moov` 头（3,000 MiB 模拟文件）触发熔断并路由至 mock fMP4 通道（warmup=2, iter=20） | `0.594 / 0.752 / 1.008` | `0.089 MiB` | `< 100.0 ms` |

---

## 4. 全能保底通道：`ZeroDiskFmp4StreamUploader` (`fmp4_universal`)

针对 MKV / WebM / TS 容器或含 DTS / AC3 等非标音轨的媒体，`ZeroDiskFmp4StreamUploader` 将视频流 `-c:v copy`、音频按需转码为 AAC 输出至 `pipe:1`，并利用 MTProto `upload.saveBigFilePart` 支持 `file_total_parts = -1` 与分块乱序上传的特性实现零落盘直传。

> 💡 **队列与内存边界**：`ZeroDiskFmp4StreamUploader` 自身**不分配** `SlidingWindowRingBuffer`，其 Python 侧核心缓冲为有界上传队列 `chunk_queue`（类默认 `queue_size=12`；引擎调用点按 `max(12, workers_count * in_flight_count * 2)` 计算，在默认 PikPak 参数 `2 × 1` 下为 `12 × 512 KiB = 6 MiB`，在最高并发档 `8 × 4` 下为 `64 × 512 KiB = 32 MiB`），另加 `part_0_buffer`（512 KiB）、`pending_chunk`（512 KiB）、在途分块、`fragments_meta` 及独立 FFmpeg 子进程内存；单文件 MPEG-TS 重封装开启 `auto_small_file_mode=True` 时，总输出 $\le 10\text{ MiB}$ 前会先暂存分块以判定走小文件 RPC。PikPak 分卷另计共享页池和可选 L0 头部数据，详见 [部署指南](../guides/DEPLOYMENT.md)。

### 4.1 六项生产级安全保障机制
1. **单块前瞻缓冲（1-Chunk Lookahead）**：始终在内存中扣留最新 1 个 512 KiB 分块（`pending_chunk`），仅当后续读到新字节时才将前一块以 `file_total_parts = -1` 发出；遇到 EOF 时将该 `pending_chunk` 作为尾块声明真实 `total_parts`，彻底根除流大小恰为 512 KiB 整数倍时触发的 `FILE_PARTS_INVALID`；
2. **顶层 Box 扫描防短读与 64 位大盒兼容**：管道读取使用 `readexactly(8)` 捕获 `IncompleteReadError`，遇到 `box_size == 1` 时读取 8 字节 `largesize`（uint64）；
3. **四处时长同步安全刷新**：递归遍历 Box 树，同步回填 `mvhd`、各轨道 `tkhd`、`mdhd` 以及 `mvex.mehd` 的真实总时长；
4. **首块 64 KiB 预留与全局 `sidx` 回填**：在 `file_part=0` 预留 64 KiB 空间，流式汇总各分片 duration ticks 后回填全局 `sidx` 索引表与 `free` 占位盒，解决 iOS AVPlayer、macOS QuickTime 与 Android ExoPlayer 进度条归零或无法拖动的问题；
5. **异步排空 `stderr` 防管道死锁**：后台协程持续排空 FFmpeg 子进程 `stderr`，防止长视频日志填满 OS 管道缓冲区挂死进程；
6. **全局并发信号量限制**：通过模块级 `asyncio.Semaphore(2)` 限制全局并发 FFmpeg 进程数 $\le 2$。

### 4.2 分片策略与 SAP 不变量 (`-min_frag_duration 2000000`)
- **关键帧起始分片**：FFmpeg 命令采用 `-min_frag_duration 2000000` 配合 `frag_keyframe`，使每个 fMP4 分片只在视频关键帧处开启（且距上一分片起点 $\ge 2\text{s}$），确保每个分片的首视频样本均为关键帧（SAP），消除客户端 seek 后的花屏撕裂；
- **如实标记 `starts_with_SAP`**：解析每个 `moof` 中视频轨 `trun` 的 `first_sample_flags`（契约值 `0x02000000`）如实写入 `sidx`，并在首次构建命令时执行模块级缓存的 `ffmpeg -h muxer=mp4` 能力预检。

---

## 5. 音画同步（A/V Sync）与关键帧切分边界（对齐条件与时间切分降级）

在不重编码视频（`-c:v copy`）的硬约束下，视频切点受限于关键帧（GOP 量化，通常为 1~5s），而音频转码精确到采样点（毫秒级）。若直接按纯时间切分，视频解码起点可能回退至前一个关键帧 $K$，从而在切口处产生 $|S - K|$ 的音画错位风险。系统优先对齐真实关键帧。fMP4 规划器在没有可用关键帧时间轴或允许窗口内没有关键帧时会回退到时间切点；是否标记为盲切由 §5.2 的规则判定。**时间切点不保证落在真实关键帧上**。

### 5.1 关键帧探测路径与对齐条件（何时对齐 $S = K$）

1. **VSSE 通道 (`app/core/vsse_provider.py` :: `plan_vsse_volumes`)**：
   - 解析 `moov` 后直接使用视频轨 `stss`（1-based 同步样本表），强制每个分卷起始样本落于 `stss` 关键帧上；
   - 若 `stss` 缺失或为空，按 ISO/IEC 14496-12 语义视为全帧均为同步样本（`range(1, total_v + 1)`，常见于全 I 帧编码）；
   - 若 `moov` 无法定位/损坏或剩余区间超出阈值且无合法关键帧切点，抛出 `IsoBmffError` / `UnsupportedMp4LayoutError` 熔断降级至 fMP4 通道。
2. **fMP4 通道 (`app/core/pipeline/engines/pikpak/fmp4.py` :: `probe_fmp4_media` + `app/core/iso_bmff/fragmented.py` :: `plan_video_fmp4_parts`)**：
   - **关键帧时间轴来源（按优先级）**：
     - **复用 VSSE Stage 0 元数据**：若由 VSSE 熔断降级并透传了 `probed_metadata`，直接基于其 `stss` / `stts` / `elst` / 首条 `ctts` 计算 `keyframe_pts_s`；
     - **MKV / WebM (`.mkv` / `.webm`)**：调用 `MkvCuesProber.probe_from_url`，通过 HTTP Range 读取头部 `64 KiB`（`0..65535`）定位 `SeekHead` → `Cues`，再读取 `Cues` 块（初始 `64 KiB`，硬上限 **`16 MiB`**）提取 `CueTime`；
     - **MP4 / MOV / M4V (`.mp4` / `.mov` / `.m4v`)**：调用 `Mp4StssProber.probe_from_url`，先读头部 `128 KiB`（`0..131071`）查找前置 `moov`（抓取上限 **`16 MiB`**）；若未命中则按尾部窗口（`> 500 MiB` 文件起手 `4 MiB`，否则 `1 MiB`，倍增至上限 **`16 MiB`**，候选预算 64 个）定位后置 `moov`，综合 `stss` + `stts` + `ctts` + `elst` 计算关键帧 PTS；
   - **切点对齐生效条件**：规划器按 10% VBR 安全余量（`safe_threshold = int(threshold_bytes * 0.90)`）确定目标分卷数与允许时间窗口 `[min_allowed_time, max_allowed_time]`（距上一卷起点与片尾均至少留出 `2.0s`）。**仅当** `keyframe_pts_s` 非空**且**该窗口内至少存在一个候选关键帧（`valid_cues` 非空）时，才选取距 `target_candidate` 最近的关键帧作为切点（$S = K$，`is_blind=False`）。

### 5.2 何时降级为按时间切分（Time-Based / Blind Cuts）

以下任一条件触发时，fMP4 规划器不会中止任务，而是降级为基于时间的候选切点 `target_candidate`：

1. **全片降级为按时间切分（全部分卷 `is_blind=True`）**：
   - **容器不受关键帧探测器支持**：如 `.ts` / `.m2ts` / `.mts` / `.avi` / `.wmv` / `.flv` 等不走 `MkvCuesProber` 或 `Mp4StssProber`（`keyframe_pts_s` 恒为 `None`；MPEG-TS 仅补齐时长与音视频编码元数据）；
   - **网络请求超时或失败**：Range 读取受 `cdn_bulk_timeout`（`connect=5.0s`, `sock_read=15.0s`, `total=None`）约束，`HEAD` 取文件大小受 `cdn_liveness_timeout`（`total=10.0s`, `connect=5.0s`）约束；超时、`aiohttp.ClientError`、非 200/206 状态或 CDN 忽略 Range 返回过大响应体（`> expected * 4`）均被非致命捕获并返回 `has_cues=False`；
   - **索引缺失、超限或解析异常**：MKV 缺少 `SeekHead`/`Cues`、MP4 缺少 `stss` 或 `moov` 超过 `16 MiB` 探测上限 / 尾部扫描未命中、或解析抛出任意异常，均返回 `keyframe_pts_s=None`（若连时长也缺失，则按 `max(10.0, size_bytes / 2 MiB/s)` 兜底估算总时长）。
2. **单切口局部降级为按时间切分**：
   - 即使全片成功探测出 `keyframe_pts_s`，若某个内部切点的允许窗口 `[min_allowed_time, max_allowed_time]` 内没有任何关键帧（例如超大 GOP 或窗口过窄导致 `valid_cues` 为空），该切口回退到未对齐的 `target_candidate` 并记录告警日志；规划器随后用全部已探测的关键帧判定从该切点开始的分卷：只要有一个关键帧满足 `abs(pts - start_sec) < 0.05` 秒，即使它在允许窗口外，该分卷也为 `is_blind=False`；否则标记为 `is_blind=True`。例如，时间切点为 `10.00s`、窗口外有 `10.02s` 的关键帧时，切点仍为 `10.00s`，分卷按非盲切校验时长。

### 5.3 Seek 护栏、时长校验与断点隔离

- **`-noaccurate_seek` 与 MKV/WebM 正向超调量 $\epsilon = +0.18\text{s}$**：
  - 凡 `start_sec > 0.0`（无论对齐还是盲切），FFmpeg 均附加 `-noaccurate_seek`，消除默认精准 Seek 引入的约 150ms 解码端音频前置修剪延迟，并作为时间盲切时的基础护栏；
  - 正向超调量 `seek_sec = start_sec + 0.18` **仅在 `start_sec > 0.0` 且输入为 MKV/WebM（`is_mkv=True`）时启用**，用于规避 MKV 解复用器在关键帧边界因浮点精度回退至上一关键帧（Demuxer N-1 fallback）导致的数秒画面重复或空洞；MP4/MOV/TS 等非 MKV 输入保持 `seek_sec = start_sec`。
- **分卷时长容差**。非盲切分卷的上界容差为 `+max(2.0s, 5%)`，盲切分卷为 `+max(30.0s, 15%)`。下界校验保持一致。

### 5.4 PikPak 分卷读取和传输时间预算

新建的 `fmp4_universal`、非 MP4 直接降级、VSSE 熔断以及 TS 重封装超限分卷均走回环 Range 代理。头部缓存只提供已有字节。本地文件仍由 FFmpeg 读盘。已有 v1 计划按签名中的 `identity.paged` 恢复。首次探测、预检和缩略图请求单独执行。

- TS/M2TS/MTS 从 `main` 单输入解复用，保留音轨映射。源不超过 32 MiB 时用 256 KiB 页，音频可直接复制时也用单输入。其他分卷由视频、音频游标共享页池和在途请求，常规页 2 MiB。连续读到第三页才预读一页，此后每连续两页增加一页，最多 2～4 页且保留前台空间。跳转时撤销该游标独占的预读，队列满或完成 95% 媒体时停止预读。结束一次 FFmpeg 读取时回收在途任务，完成的页可跨卷复用。
- 队列从首次分块 RPC 发出计时，取得 `UploadMediaRequest` 返回的文档即结束。排队等全局信号量、后续发帖、编辑和回执对账均在窗口之外。组装中不强行取消。Telethon 可以用同一上传句柄重试组装请求，重试耗尽且结果不明时保留计划等待核对，禁止自动重传整卷。临时分块缺失原因可能有多种，2400 秒是本地风险预算，Telegram 没有承诺固定有效期。
- 全程媒体处理速度从获得 FFmpeg 信号量后开始计时，包含首块发出前处理的媒体。分块确认速度和临时分块风险从首块 RPC 发出开始计时。每 5 秒采样，取最近约 180 秒和全程两种速度中较快的值，估计剩余媒体处理时间与上传积压。首块发出至少 300 秒后，若已耗时间、预计剩余时间及 90 秒余量之和连续 90 秒超过预算，且预计还需至少 120 秒、剩余媒体超过 5%，则中止该卷。另有 240 秒无输出且无确认的停滞保护。限流冷却期间暂停判定并保留样本和风险持续时间，冷却耗时计入风险窗口。暂停和取消沿用原控制路径。
- 持续慢流默认触发父卷局部二分。仅本次同文件执行中，按后续卷时长和近期实测耗时比例预判风险，跳过已发送、暂存、待确认和已有缺口的卷。成功组装后按本次流处理至组装成功的耗时刷新估计，证据超过 1800 秒失效。可选预切未找到可靠切点时尝试原卷，预测意图不跨重启保存。实际失败要求重切时先保存 `needs_cut`，找不到安全切点或子卷失败时沿用缺口、占位及手动补传流程。两种切分均先持久化子卷计划再上传，共享故障仍按原范围处理。
- **卷数建议**。`PIKPAK_FMP4_SIZING=observe` 只读已有关键帧，不为建议发起请求，原有慢流保护和固定切分照常工作。`off` 关闭新增预测。`apply` 仅对创建时同时开启多卷实验、签名中含 `identity.sizing_version=1` 的计划生效。原始直传、VSSE、单文件和本地发布不参与。手动补卷和已有可复用成果的范围不做预测预切。
- **计算方法**。以完整 moof/mdat 的时长和字节估算当前前缀，按近期局部码率外推余段。下个主卷先用文件预计体积与时长的比值。读取等待已包含在媒体速度内。剩余耗时取剩余媒体处理时间和未确认输出传输时间的较大者，积压、在途与延迟发送的首尾块只计一次。运行中保留 2400 秒含 90 秒余量的风险窗口。候选每卷净预算独立设为 1800 秒。卷数下界取预计体积除以硬上限的 90%、预计耗时除以净预算两者向上取整后的较大值。按卷数递增搜索关键帧组合，逐段复核时长、预计字节和耗时，每段另计 64 KiB 的 sidx 预留。同卷数优先让负担最重的一段占用预算最少。
- **应用范围**。预测仅使用当前文件本轮的证据。短于 390 秒的成功样本只能放宽原估计，不能延长证据期限。遇到普通限流冷却时，本次传输的速度样本不再参与卷数预测；非 Premium 账号常见的 `FloodPremiumWaitError` 单列退避，不污染该冷却判定。冷却结束后，子卷和手动补卷继续沿用原慢流保护。换链和重跑也会作废旧证据。未开始的主卷可在已有代理上按下界做局部探测，探测期间换链则放弃预切。正在传输的主卷只使用已缓存切点，持续超时或超量风险满足观察期且整组切点可行才会提前中止。没有完整组合则继续原卷。停滞、实际超限、分块过期等仍走原有强制恢复路径。
- **MPEG-TS 时长与盲切保护**。远端 MPEG-TS 缺少源时长时，先以有界 HTTP 206 读取 128 KiB 头部与 256 KiB 尾部（共 384 KiB）解析 90 kHz PES PTS 锁定总时长，再在 PMT 声明音频且前 128 KiB 未见音频包时按需追加至多 1 MiB 头部以补齐音频起始前导；追加超时不丢弃既有头尾时长。188 字节 TS 和 192 字节 M2TS 共用同步字节定位，并在各窗口内展开 33 位 PTS。缺少可信时长时停止新建 TS 分卷并允许重试。逐卷读取和局部切分前在有界窗口内调用 `probe_keyframe_before`（单次超时 45 秒，保持 2 MiB `probesize` / 2s `analyzeduration` 以保留带音轨 TS 的 AAC 音频起始前导 `format.start_time`）探测真实关键帧，仅对两侧均未保存成果的盲切点通过 CAS 调整；遇到冷 CDN 超时或 I/O 异常时绝不静默降级为“已对齐”，而是由 `align_blind_right_edge` 借已预热的代理缓存重试一次，仍失败则 fail-closed 抛出可重试任务错误，避免发出落在 GOP 中间的坏边界。文件起点存在音频前导（$\le 0.1$ 秒）时仅对起点放行视频首包偏移，非起点与衔接仍严格零容忍。TS 盲切主卷按实际包时间校验首尾，无法证明覆盖时保留缺口。分卷组在新版接受过音频前导证据后须使用支持该规则的版本完成结算。
- **强制切分中断与降级**。`identity.timing_version=2` 独立于 v1 二分或 v2 多子卷布局。主卷必须重切时，先保存 `needs_cut=true`，再探测与右侧盲切主卷的交界。若此时中断，恢复时允许左卷保留这一标记，两侧仍须没有上传、发送等成果才能调整边界。旧版 `7bdc603` 会因左卷已有该标记跳过校正，可能沿用估算边界保存子卷。关闭开关后仍应使用当前版本完成未结算计划，再降级。
- **离线对照**。`suggested_parts` 是估算，`applied_parts` 仅在计划 CAS 成功后记录。按同一完整文件核对 `planned_parts`、`delivered_parts`、`undelivered_s`、缺口和未决操作。缺交不能计为节省。按尝试比较预计值、实际耗时、原因、积压、在途、重试净荷 `retry_B` 和下述传输计数。代理用最多 1024 个合并区间统计重复实读 `source_repeat_B`，高度离散时为下界。每 5 秒采样服务进程和本次 FFmpeg 的 RSS 之和，`sampled_peak_rss_B` 含共享服务内存，可能漏掉短峰值，并发时不能按卷相加。容量还须为页池、在途预读、上传队列、并发 RPC、首尾块、可选补块缓存和各 FFmpeg 进程留空间。
- **匀速模拟**。`tests/core/test_fmp4_sizing.py` 使用虚拟时钟和合成计数器，将媒体时长归一为 900 秒，每 5 秒更新一次进度。5872、4078、3361、3003 秒四种独立假设下，原卷均在 390 秒中止。2310 秒净预算分别至少需要 3、2、2、2 卷，1800 秒候选预算分别需要 4、3、2、2 卷。第一种情形二分后仍两次中止，约 315 MiB 已确认却没有成品。对照计入补齐全部媒体的工作量和额外分卷开销。各组不能相加，模拟结果不能代替 #85 的实际验证。
- **回环验证**。`tests/core/test_fmp4_range_replay.py` 通过本机 Range 服务回放合成的 TS、MP4 和 MKV，逐帧对比三卷拼接顺序与源视频的解码哈希。FFmpeg 读取本机分页代理时仍可在网络中断后重连，正常到达文件末尾则停止读取，避免从文件末尾再次索取不存在的数据。
- **提前收卷**。`PIKPAK_FMP4_EARLY_CLOSE=off` 默认关闭（`#105` 结论：尚缺自然长时慢流触发证据，维持默认关闭）。`observe` 只检查输出并记录候选。`apply` 仅供受控验证，要求创建时启用多卷布局并写入 `identity.early_version=1`。仅处理使用分页代理、无已有成果的新主卷。预切、手动补传、旧计划和其他通道保持原契约。每次只收当前前缀，默认重新定位余段。
- **触发和停止**。在接纳下一对 moof/mdat 前计算完整长度。前缀含队列、在途、首尾块及未满块，扣除已确认净荷后按确认速率估计排空时间。下一片将超出容量、耗尽时间余量，或持续时间风险达到 45 秒时，才尝试在当前边界收尾。冷却、换链、重试、已越界或排空时间不足时放弃。原有超量、慢流、停滞和用户控制仍可中止。日志中的 `candidate_s`、`keep_B`、`confirmed_B` 区分候选范围和已确认字节。`inspected_B` 为检查过的首样本字节，来自原管道，不发额外探测请求。重开计入下一卷的实读与重复实读。
- **可验证范围**。当前只接受单轨 avc1，要求有效 avcC、固定样本时长和连续 tfdt。逐片检查 trun 数据偏移、长度、首样本或逐样本依赖标志和真实 IDR（允许与 avcC 一致的重复 SPS/PPS），按每个样本的显示时间核对同片解码区间的完整排列，允许片内 B 帧重排。由 FFmpeg 时间日志核实源起点，保存轨道时钟、帧时长、显示延迟、配置和两侧首个访问单元的 SHA-256。开放 GOP、可变帧率、带音频、片头超限、索引不足或证据不全时放弃优化。每片最多分析 64 KiB moof、4096 个样本和 2 MiB 首访问单元，提前收卷的片头缓冲上限为 512 KiB。观察模式遇到更大的 moof 或 moov 时停止提前收卷分析，沿普通路径以最多 64 KiB 的窗口转发，保留视频轨道、时钟、尺寸及分片时长。超大 moov 不预留 sidx。仅在首块仍能更新 moov 长度且 mvex 不超过 64 KiB 时补入缺少的 mehd，否则保留原始 mvex。moof 和 mdat 之间有额外 Box 时，观察模式和未提交边界的普通主卷均回退透传，索引计入中间字节。已保存的子卷边界无法复核时停止。无需缓存整个 GOP。每个活动上传另预留大小文件协议判定的最多 10 MiB 暂存，超过后释放，内存规划还须计入前述并发开销。
- **恢复顺序**。下一片的字节不会进入当前上传队列。先用一次 CAS 保存父卷、两个子卷、边界和签名，再按前缀实际时长刷新 sidx/free、mvhd、tkhd、mdhd 和 mehd，以原文件 ID 发送尚未提交的首尾块。恰好整块时使用最后一个完整块收尾。确认前中断则按保存的范围重建，禁止重跑已退役的父卷。后续使用独立文件 ID，按保存的起点重开或继续顺读，并复核配置和 IDR。全部子卷覆盖连续后才交付。关闭实验仍按原证据恢复已提交边界。
- **连续顺读**。`PIKPAK_FMP4_CONTINUOUS=true`（`#105` 方案 A 默认启用，配合默认 `PIKPAK_FMP4_SPLIT_FANOUT=3`）。开启后只为使用分页代理和 v2 多卷布局的新队列计划记录 `identity.continuous_version=1`，要求 MPEG-TS、已识别 H.264 且未探测到音频。运行时还须证明输出只有一条 avc1 轨。固定帧率由实际输出的每个 `trun` 核验，计划标记仅表示候选资格。MP4、MKV、含音频或其他不匹配的布局自动沿用原逐卷路径。在 `--no-dev` 纯生产依赖 3 样本实测中，无音轨 TS（`volumes.ts`）本地代理服务字节下降 `61.54%`（FFmpeg 启动 `3 → 1`），该样本的 PikPak 源读未变，含音轨 TS（`volumes-audio.ts`）在该候选组回退到逐卷模式，三卷音频覆盖达 `32.000s / 32.000s`。手动补缺逐卷定位，已组装、已上传、已发送、未决或未选中的范围截断可共享区间。重启不恢复游标，关闭开关（设为 `false` 并重启）仍按保存的身份、范围和校验规则逐卷处理。起点为 0 且通过回环 HTTP 使用 `-seekable 0` 时移除冗余 `-ss 0`，避免高码率首帧探查超出缓冲后触发不可回退的 seek 丢弃首 GOP。
- **逐卷回退**。遇到显式逐样本时长（包括使用默认样本大小的分片）、单个分片超过 4096 个样本或访问单元超过 2 MiB 时，关闭共享进程，用新文件 ID 从当前未完成卷重新开始，本次任务的该文件剩余卷也逐卷处理。已对齐边界、已保存的子卷、关闭开关后的恢复和手动补缺仍须通过逐卷包时间戳、范围、索引和上传校验。对仍有盲切点的主卷，回退后先尝试对齐，再按两端的实际包时间执行相同的严格验证。对没有重排的 TS 视频，若相邻 DTS 间隔为标称时长的一至两倍，按该间隔报告实际样本时长，不改写 PTS 或 DTS。无法验证的跳变、损坏的分片或已保存的提前收卷边界证据不允许降级跳过。
- **时钟和收尾**。一次 FFmpeg 只映射一个输入，输出每个 GOP 时核对 IDR、时钟、序号和各个采样。TS 允许重复与 avcC 相同的 SPS/PPS，拒绝片内配置变化。卷内 mfhd 从 1 开始，tfdt 扣除此前累计的解码时间，保留 CTS。每卷分别回填 sidx 和时长。若盲切点落在片内，可将两侧都没有任何成果的相邻主卷边界前移到本片 IDR。前移不得超过左卷时长的四分之一，左卷至少保留一秒。一次 CAS 只改这两卷的范围并冻结右卷起点，禁止同时写入其他成果。提前收卷另按上述父子卷流程提交。源末尾读到 EOF，已有计划内的短尾即使只有一个独立视频帧也保留。无法证明完整覆盖时停止本卷，沿用缺卷和局部切分流程。
- **资源与恢复**。顺读进程全程占用一个全局 FFmpeg 名额。保留初始化头、下一片头和首帧，每个头最多 64 KiB，每个访问单元最多 2 MiB。卷间关闭投机预读，暂停代理继续取页，保留共享页和正在读取的请求。上传队列、连接、文件 ID、前缀、首尾块、确认量、计时和捕获均按卷重建。失败或取消后排空进程并释放名额。重试仅重开未完成范围，不依赖测试捕获。
- **对照方法**。运行 `uv run pytest -q -s tests/pipeline/test_continuous.py`。用同一合成文件、512 KiB 页缓存和模拟 RPC 核对完整交付、包和帧哈希、起播与拖动。计数包括 FFmpeg 启动、Range 次数、实读、重复、未使用预读、上传及确认净荷、卷数、耗时和每 10 ms 采样的测试进程树 RSS。RSS 含测试用内存副本和子进程，可能漏掉短峰值。音频对照单列预滚和视频起点之后的采样覆盖。真实网络、播放器和生产容器限额验证留待 #85。
- **AAC 反例**。`tests/core/test_fmp4_aac_boundary.py` 用 48 秒合成 TS、0 或 3 个 B 帧，在第 12 片后拆分。仅在生成合成样本时用 `-aac_pns 0` 关闭感知噪声替代，隔离重启解码器对尾帧噪声的影响。FFmpeg 8.1.3 系列开启该功能时，预滚一片仍可能出现尾帧差异。各轨以时间基公约数选择共同原点，避免音轨时间戳下溢。逐包 SHA-256、恢复后的 PTS/DTS、视频解码帧和音频样本数一致，第二段独立解码的首个 AAC 帧仍不同。AAC 重叠相加需要上一帧的解码状态。实验中多解码前一片再丢弃重叠采样可恢复摘要，直接携带重叠片会重复音频。未来启用前要求逐轨样本无增减、预滚裁掉后边界 PCM 与连续解码一致，并在 #85 对目标播放器独立起播和拖动做盲听对照，排除爆音、静音、重复和音画漂移。当前所有含音轨布局均沿用既有路径。
- **局部替换**。默认配置 `PIKPAK_FMP4_SPLIT_FANOUT=3`（`#105` 方案 A 默认启用；设为 `0` 可回退原 v1 二分布局）。值 `2`、`3`、`4` 为新计划保存 `layout_version=2` 和首次切分份数，独立于组装账本版本和数据库结构。旧布局沿用原签名及二分规则。每次只在固定父范围内取关键帧，缓存不够时按目标位置局部探测。每段至少 1 秒。子卷真正超限、慢流或分块失效且不能复用时，允许再二分一次。每个主卷最多 8 个叶子，单文件最多 1024 个节点（含被替换的父卷）。越界停止切分。修订冲突会重读任务并停止本次执行，保留胜出版本供恢复对账。
- **时间精度**。新计划在身份信息中记录 `timing_version=2`，保留探测到的源时长精度，视频切点和片尾均按轨道时钟校验。旧计划若以毫秒为单位保存了源时长，仅在需要重新读取 MP4、MOV、M4V、MKV 或 WebM 的末尾子卷时复核源时长。复核结果按毫秒舍入后必须与原计划一致，否则保留缺口。精确终点随组装输入和媒体引用保存，原计划签名与已有回执保持不变。
- **交付与结算**。例如 3.2 再拆成 3.2.1 和 3.2.2，3.3 的文件名、绑定与链接不变。按时间顺序遍历叶子，分别组装并保存媒体引用。仅在实际输出的首个视频片段可随机访问、每条输出轨的解码和展示时间连续、首尾覆盖父范围、每一对相邻采样衔接时发送。音频按包起点选取，先用相对时间戳检查首尾偏移，再换算到文件时间轴。恢复和结算时考虑浮点精度，偏移达到一整包时拒绝交付。证据不足时保留无关卷及确认回执。生产路径不缓存整段输出，也不依赖测试捕获文件。
- **目录与补传**。新布局每个被替换主卷共用一张目录，优先编辑占位消息。文案可能超出 1024 个 UTF-16 单元时省略文件名及时间，保留卷号和链接。未知结果先回读。等待验证的媒体不计入缺卷，手动补传只读取缺口或其替代范围。每个文件的所有叶子和必要目录确认后，同一事务写历史、保存轻量映射和源清理义务并移除计划。清理重试不重发媒体。
- **视频块全部确认后**，队列停止换链和 FFmpeg 重试。可选缩略图遇连接中断或超时会回到流开头再传一次。客户端重试耗尽或缩略图分块被拒绝时允许无封面组装。占位卡仍需海报。组装复用同一视频输入、属性和已上传的缩略图。明确属于单卷的媒体或分块参数错误会记录缺口并继续其他卷。目标频道无效或账号被禁止发帖时，停止发布并保留已有回执。组装结果未知时停止自动重试，保留计划与源。此时尚未发帖，无法通过频道消息确认组装结果。普通恢复默认只保留临时输入，允许其他卷继续。
- **组装账本**。`journal_version=2` 保留原计划身份、签名和稳定卷号。旧记录按原作用域登记待核对请求。流结束后、封面上传之前，原子保存输入代次、文件 ID、块数、大小、属性、轨道范围、首块已用秒数和墙钟时间。组装前记为结果未知并预扣尝试额度。明确缺块时先标记待修复，拿到 Document 后原子替换为媒体引用和绑定。写入失败停止后续调用，重启从最后一次成功提交的记录恢复。首次输入提交前崩溃，没有持久证据可复用。
- **实验性复用**。`PIKPAK_FMP4_REUSE_INPUT` 默认关闭。开启后，普通恢复仅尝试一次可核验的 InputFileBig，允许不带可选封面。按首块已用秒数加确认后的墙钟间隔估龄，达到 2400 秒减 90 秒余量、墙钟回拨或输入不符则保留记录。检测到回拨会持久标记当前代次，时钟恢复后仍禁止复用该代输入。每代最多两次组装调用，按客户端请求重试上限加一次首发预扣，每代共 12 次，重试次数无限时不调用。额度只表述上限。明确拒绝原输入后可手动补传。
- **提前收卷的小文件恢复**。按实际输出大小选择协议，至多 10 MiB 的前缀使用 `InputFile`。即使开启复用，普通恢复也会保留已持久化的 `uploaded` 或 `requested` 小文件记录，等待人工处理，不自动重读前缀或再次组装。若在保存上传记录前中断，已提交的分卷边界仍然有效，恢复时可能重新读取该子卷。
- **消息账本**。发送前在同一个事务中写入待核对操作与 `system_settings` 的私有 `_internal.volume_send:` 索引，按已验证发送账号和 random_id 定位。连接前订阅，认证完成前最多暂存 2048 条更新。身份确认后在后台写入，发布对账会等这批写入完成。原始更新和 RPC 映射只更新索引，不重写任务参数。核对原 peer、消息 ID、媒体和文案，重复候选、冲突或扫描用尽均保留。回读最多 10 页，每页 100 条，限时 20 秒。新视频文案附带稳定计划标记及卷号。映射冲突时，人工指定的消息 ID 必须在原目标通过媒体和文案回读，再与回执一起原子提交。结果未知的编辑只核对原消息。编辑明确被拒且原卡未变时可追加。首次编辑前或明确拒绝后，如原目标仍可访问且原 ID 返回明确的 `MessageEmpty`，可追加替代消息。仅有空读、权限异常或原卡被改动时停止。确认或明确撤销意图时在同一事务删除索引，单独删除任务也会删除所属索引。取消、暂停和清空已结束任务会保留未决记录。
- **缺块处理**。队列组装明确报告缺块时，默认进入卷级恢复。`PIKPAK_FMP4_PREFIX_REPAIR` 默认关闭，不分配缓存。开启后仅可补发同次大文件上传的原始输出块 0–7，每块最多 512 KiB。首块 RPC 发出不足 2670 秒时，使用原文件 ID、缺块编号和最终块数补发一次。若补发超时且首块年龄仍小于 2700 秒，只再请求一次原组装。补发被明确拒绝、超窗、未命中缓存或再次缺块均记录原因并交回卷级恢复。时间阈值只用于本地决策。
- 非队列兼容路径在发送时遇到缺块，若本次实际流式上传已达 45 分钟（不含等信号量），或同一卷连续两次缺块，则升级为 `PartTtlExpiredError`。仅首卷发出前可调整总卷数，最多重规划 3 次。已有送达消息时保留消息并停止整文件重规划。
- `stream_attempt` 是本卷视频流的尝试序号。队列路径的 `thumb_attempts`、`repair_attempts`、`assembly_attempts` 分别统计本次尝试中应用发起的封面、补块和组装调用，不展开 Telethon 内部重试。`assembly_s` 从最后一次组装调用开始计时，到取得文档或该次尝试结束为止，排除封面上传与补块时间。`thumb_B` 单列提交的封面大小。`sent_B` 包含补发请求载荷 `repair_B`，补发确认单列为 `repair_ack_B`，不重复增加视频进度 `ack_B`。这些计数不能直接换算成链路流量。
- 观察 `fMP4 part` 的源响应载荷、Range 次数、缓存命中、源等待、分块请求载荷（含重试）、成功确认载荷、并发 RPC 累计耗时、组装时间和估计余量。`source_Bps`、`ack_Bps` 为同次尝试的有效吞吐，排除协议开销。旧直连计划没有代理计数。按文件汇总用 `fMP4 proxy` 行，包含预读淘汰和结束时仍未被前台请求的整页字节，以及页池与在途抓取峰值。跨卷复用时不要累加各卷的待用页。
- **断点规划签名防混拼 (`compute_fmp4_plan_signature`)**：将每个分卷的 `(part_index, start_sec, end_sec, is_blind)` 纳入 SHA-256 规划签名，避免断点恢复时因探测降级为时间盲切而与先前关键帧对齐的分卷检查点错位拼接。

---

## 6. E2E 捕获取证模式 (`E2E_CAPTURE_MODE`)

生产模式下流式切片严格零落盘；当显式开启 `E2E_CAPTURE_MODE=true`（需重启）时，系统为每个发布条目在 `E2E_CAPTURE_DIR`（默认 `data/e2e_capture`）留存三份证据供离线取证：
1. **E1 源快照**：独立 provider 全量顺序下载源文件；
2. **E2 切分产物**：挂接在上传流内（VSSE 走 provider 装饰 tee 并强制 `force_fresh`，fMP4 走伴随入队的 capture sink），证明“实际上传的即是这些字节”；
3. **E3 Telegram 镜像**：发布后由 `scripts/e2e_tg_mirror.py` 离线回拉，并由 `scripts/e2e_compare.py` 执行 A1~A5 五项断言对比（详见 [E2E 验证指南 §5.1](../testing/E2E_GUIDE.md)）。

---

## 7. 私有暂存与回收

私有暂存独立于 `E2E_CAPTURE_MODE`，默认 `PIKPAK_FMP4_STAGING=false`。启用时必须同时配置实际发送账号的 `PIKPAK_FMP4_STAGE_SENDER` 和专用私有广播频道的 `PIKPAK_FMP4_STAGE_CHANNEL`。缺失或格式错误会阻止启动。直接交付、发送账号不匹配或暂存频道与目标相同都不会新建暂存。关闭开关后仍可按原身份核对、刷新和回收旧记录。

`VolumeDelivery.retain` 仅在等待相邻卷且单卷时间证据通过时尝试。使用原 Document 发消息，额外意图、随机 ID 和专用标记与目标完全分离。每个文件最多 8 个位置。丢失映射时自动核对最近 100 条消息。已发送但未确认的操作只回读。完全相同的媒体绑定和暂存频道可共享未释放来源。原始更新按发送账号和 random_id 索引，具体消息再核对频道、ID、发件方向、标记、文档、转发和编辑状态。

`Source.run` 的 30 秒超时覆盖连接核验、Telegram 调用及其间的账本读写。首次读取账本、异常记录和最终计数写入在计时区间外，取消时还需等待正在提交的写入结束。整次操作可能超过 30 秒。

发送结果未知且未取得消息 ID 时，操作者须先停止任务并人工核查原频道完整记录。使用「确认未发出」时，服务端还会检查最近消息、按唯一标记搜索原频道历史并复核账本。解除阻塞只允许重试原媒体，不删除消息。目标全部交付后仍保留 `released` 意图，迟到的发送映射会使记录重新进入核对列表。详见[操作与回收条件](../guides/DEPLOYMENT.md#私有暂存)。

`volume_staging.sync` 在分卷 CAS 中登记依赖，目标视频或该范围的替代叶子全部确认时释放。最后一个依赖确认后关闭共享入口，独立回收义务保留在私有设置命名空间，文件结算和源清理均不消费它。目标交付先完成相邻校验，回读原暂存来源并持久化引用。明确过期时再刷新一次。只有可访问频道明确返回对应 MessageEmpty 才按来源删除处理，普通读取失败、权限丢失、媒体变化、未决目标均保留证据。若目标明确拒绝刷新后的引用，普通重试继续复用原媒体。用户也可停止任务，在无未决交付时按任务版本和卷标识将该卷转为缺卷。过期证据绑定到具体依赖与引用指纹。服务端回读原消息，在同一事务内复核已保存的引用、暂存映射和依赖。引用发生变化时返回 409，请先普通重试。转为缺卷会移除该卷的媒体引用、绑定和范围证据，保留旧来源直至替代范围交付。后续「只补缺卷」会重新读取并上传该卷。管理端回收需要发送映射和精确回读，删除后复查。日志中的 rpc 是应用层客户端调用数，非链路字节，过期后刷新计数只记录已保存的引用，真实节流效果留待 #85。
