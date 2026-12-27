# 🚀 TG-Media-Hub 生产部署与容器日常运维指南 (Deployment & Operations Guide)

本文档提供 TG-Media-Hub 的容器化部署（Docker Compose）、裸机虚拟环境部署、HTTPS 反向代理配置（Caddy / Nginx）以及容器数据卷备份、热更新与优雅停机等日常运维指引。

---

## 1. 推荐部署方式：Docker Compose

PikPak 分卷发布请保留同一份 SQLite 数据库和原发送账号。方案 A 默认启用两项能力。**`PIKPAK_FMP4_SPLIT_FANOUT=3`**（新建队列 fMP4 计划采用 v2 多子卷布局，首次局部切分 3 份）与 **`PIKPAK_FMP4_CONTINUOUS=true`**（仅对分页代理下的无音轨闭合 GOP H.264 TS 共享单次 FFmpeg 顺读会话；带音轨 TS、MP4、MKV 等不匹配布局自动安全回退原逐卷路径）。在 `--no-dev` 纯生产依赖隔离环境的 3 样本对照中，方案 A 峰值进程 RSS 约 `203 MiB`（相对全关基线 `199 MiB` 增量约 `+4.3 MB` / `+2.1%`），无音轨 TS 本地代理服务字节下降 `61.54%`（FFmpeg 启动 `3 → 1`），该样本的 PikPak 源读未变。两组均未触发子卷切分，只有候选组下载验片。

其余五项开关维持保守默认值：`PIKPAK_FMP4_SIZING=observe`（仅记录卷数建议，不发起额外探测，未在自然长时慢流获实证前不默认 `apply`）、`PIKPAK_FMP4_EARLY_CLOSE=off`（未在自然慢流触发前保持关闭）、`PIKPAK_FMP4_REUSE_INPUT=false`、`PIKPAK_FMP4_PREFIX_REPAIR=false`（受限于 `#102` 尚未收集自然缺块/长等待实证，维持关闭）以及 `PIKPAK_FMP4_STAGING=false`（仅作显式可选能力，永不默认启用）。部署时按锁文件安装 `psutil`，供进程内存采样使用。

**优先在当前版本关闭开关**。变更环境变量后，在维护窗口用 `docker compose up -d` 重建容器（切勿用 `restart`）或重启裸机进程。保留原 SQLite 数据库、发送账号与源文件。
- 回退多子卷布局：设 `PIKPAK_FMP4_SPLIT_FANOUT=0`，仅影响新建计划；已落库 v2 子卷计划、目录卡与回执仍按原布局恢复。
- 回退连续顺读：设 `PIKPAK_FMP4_CONTINUOUS=false`，立即停止共享 FFmpeg 顺读，已保存的卷范围与顺读校验约束按逐卷方式继续验证和恢复。
- 回退卷数预测/提前收卷/补块/输入复用：分别改回 `observe`/`off`/`false` 后，已提交的子卷边界、待核对回执与待处理记录仍可正常对账或手动转为缺卷补传；临时上传记录不能替代源文件。

生产默认保持 `PIKPAK_FMP4_STAGING=false`（`#105` 结论：仅作显式可选能力，严禁默认启用）；即使显式启用，私有位置也始终由运维人员显式配置，不得隐式回退到默认目标、中转群或收藏夹。启用时须同时设置 `PIKPAK_FMP4_STAGE_SENDER`（实际发送账号的 Telegram 正整数用户 ID）与 `PIKPAK_FMP4_STAGE_CHANNEL`（独立私密广播频道 `-100` + 10 位数字，无公开用户名、关联讨论组及防转发限制，且发送账号具备发帖与删帖权限）。停用时将 `PIKPAK_FMP4_STAGING=false` 并用 `docker compose up -d` 重建容器（切勿用 `restart`），保留同一 SQLite 数据库与原发送账号：系统立即停止新建暂存消息，存量暂存记录仍可正常核对、刷新引用并交付。存量积压回收路径独立于发布与 PikPak 清理：通过 `GET /api/tasks/staging/records` 查看待回收项，待关联任务补齐确认（刷新后仍被目标拒绝时可经 `POST /api/tasks/{task_id}/stage-gap` 转为缺卷补传）后，调用 `POST /api/tasks/staging/review`（`cleanup=true`）逐条执行独立业务回收；存量未清零前请勿删除并重新添加同一 Userbot（跨本地账号 ID 接管由 #100 单独跟踪）。

Docker 是运行 TG-Media-Hub 最推荐的方式，项目提供了多阶段构建的生产级镜像、非特权用户隔离及自动健康检查配置。

### 1.1 准备环境与配置文件

1. 确认已安装 Docker Engine 28.3.3+ 与 Docker Compose 2.17.0+。镜像包含 amd64 的 PikPak CLI，Compose 固定使用 `linux/amd64`。ARM Linux 主机需要可用的 amd64 仿真。

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:c3ca9ef5aa655fc9a528ee9f409dcd60f0a99d9c14a1a8cc6c52a96834a320c0 -->

如果宿主机无法运行 Docker Engine 28.3.3 或更高版本，必须使用宿主机防火墙规则限制已发布端口（默认为 8500），阻止不受信任的外部访问；确保规则也适用于 Docker 发布端口的转发流量。

<!-- /coderabbit-ai-generated:v1 -->

2. 获取项目代码（公开仓库直接 HTTPS 克隆即可）：
   ```bash
   git clone https://github.com/anonham/TG-Media-Hub tg-media-hub
   cd tg-media-hub
   ```
3. 创建生产环境变量文件：
   ```bash
   cp .env.example .env
   ```
4. 编辑 `.env` 文件，填入核心配置项（完整字段参考 [环境变量配置手册](CONFIGURATION.md)）：
   ```ini
   # Telegram API 凭证 (在 https://my.telegram.org 申请)
   TG_API_ID=12345678
   TG_API_HASH=abcdef0123456789abcdef0123456789
   TG_DEFAULT_PHONE=  # 可选，填写自己的国际格式手机号

   # 4 个辅助 Bot Token (逗号分隔，通过 @BotFather 申请)
   TG_BOT_TOKENS=8000000001:AA...,8000000002:AA...,8000000003:AA...,8000000004:AA...

   # 首次绑定或恢复默认 Userbot 前，填入独立生成的随机密钥。
   # 至少 16 个字符、包含至少 6 种不同字符，不能复用 API_KEY。
   TG_BOOTSTRAP_TOKEN=

   # 控制台安全访问保护 (容器/公网/反代入口必须设置: 留空时控制台整体锁定并提示配置;
   # 历史别名 TG_API_KEY 已移除, 残留该变量且未设置 API_KEY 时启动直接报错要求改名)
   API_KEY=your_secure_password_here
   CONSOLE_REQUIRE_API_KEY=true
   SECRET_KEY=your_jwt_signing_key_here

   # Compose 显式设置容器内 HOST=0.0.0.0 和 CONSOLE_REQUIRE_API_KEY=true。
   PORT=8500

   # 超限大文件流式切片策略 (可选: fmp4_universal | vsse_with_fallback，缺省 vsse_with_fallback)
   SPLIT_STRATEGY=vsse_with_fallback
   ```

### 1.2 启动与常用运维指令速查

默认使用 `ghcr.io/anonham/tg-media-hub:latest`。如需锁定版本，先在 `.env` 中添加或修改 `TG_MEDIA_HUB_IMAGE=ghcr.io/anonham/tg-media-hub:v0.9.0`，再执行拉取与启动命令。后续 Compose 命令会沿用该设置；升级到另一个固定版本时，先修改该值。

| 操作需求 | 对应执行命令 |
| :--- | :--- |
| **拉取 GHCR 预构建镜像并后台启动（推荐）** | `docker compose pull && docker compose up -d` |
| **从本地源码构建并后台启动** | 先执行 `docker login dhi.io` 认证，再运行 `docker compose up -d --build`（升级见第 5 节） |
| **修改 `.env` 后重新注入生效** | `docker compose up -d` *(切勿用 `restart`，`restart` 不会重读 `.env`)* |
| **查看容器健康状态与端口** | `docker compose ps` |
| **查看实时滚动日志 (后 50 行)** | `docker compose logs -f --tail=50 tg-media-hub` |
| **安全停止并退出容器** | `docker compose down` |
| **容器内 Python 诊断 / 数据卷排查** | Distroless 镜像无 shell；执行诊断用 `docker exec -it tg-media-hub python -c "..."`（示例见 `TROUBLESHOOTING.md` §5.2），排查卷文件用临时辅助容器 `docker run --rm -it -v tg-media-hub_data:/data:ro alpine sh` |
| **查看容器资源占用 (CPU/内存)** | `docker stats tg-media-hub` |
| **清理废弃旧镜像层释放磁盘** | 升级验证通过并确认保留回滚标签后，运行 `docker image prune -f` |

### 1.3 容器内存容量规划（`PIKPAK_RING_BUFFER_MB` 与并发预算）

容器内运行的应用进程不掌握宿主机或编排层注入的外部 cgroup 内存限额，代码层**不对外部容器内存配额做隐式硬编码假设**。运维人员在调整缓存参数、任务并发数或容器 `mem_limit` 时，必须按以下构成联合核算：

- **基础常驻内存（Baseline RSS）**：Python 运行时、SQLite 连接、Telethon 会话池与 FFmpeg 管道子进程（全局并发信号量封顶 $\le 2$）的基础 RSS 合计约 **`200 ~ 250 MiB`**；
- **L1 缓存预算**。Provider 上传（PikPak 单发、`raw` 分卷、VSSE）使用 `SlidingWindowRingBuffer`。PikPak 新 fMP4 分卷（含 VSSE 熔断降级）使用 `LocalPagedRangeProxy`，同一代理的音视频游标共享页池。两类缓存独立分配。开启 `PIKPAK_ENABLE_RING_BUFFER` 时，按 **生效预算 ×（活跃环形缓存数 + 活跃代理页池数）** 估算。生效预算优先取数据库 `pikpak_ring_buffer_mb`（设置范围 10～1024 MiB），环境变量 `PIKPAK_RING_BUFFER_MB` 提供初始值和回退值（默认 50 MiB）。
- **分卷在途内存**。关闭环形缓存后，L1 预算按 8 MiB × 活跃代理页池数估算。每个分页代理最多同时抓取预读窗口加一页（窗口上限 4，常规页 2 MiB，源不超过 32 MiB 时每页 256 KiB）。按每页一份组装缓冲和一份返回值估算，常规页另留约 20 MiB，再考虑 HTTP 缓冲、FFmpeg 进程和上传在途块。以两个活跃任务、每任务 50 MiB 页池、6 MiB 队列、2 个 512 KiB 在途块为例，仅上述几项加上抓取缓冲约需 154 MiB，尚未计入 L0 和进程开销。用容器峰值复核余量。
- **通道固定开销**：另需计入 Provider 预读/保序缓冲（约 `16 ~ 32 MiB`）或 fMP4 有界上传队列（默认 `6 MiB`，最高并发档 `32 MiB`）及 L0 钉死 `moov` 元数据（$\le 32\text{ MiB}$）；若触发 VSSE Tier 2 旁路非 AAC 音轨提取，还存在短时音频缓冲峰值（详见 [STREAMING_AND_SPLITTING.md](../architecture/STREAMING_AND_SPLITTING.md) §1.1）。

| 部署规格与容器内存配额 | 推荐参数组合 | 运维说明 |
| :--- | :--- | :--- |
| **紧凑配额（如 `1024 MiB` / `1 GiB` 限制）** | 设置中心将 `pikpak_ring_buffer_mb` 调低至 `16~32`（新建库可在 `.env` 中设 `PIKPAK_RING_BUFFER_MB`，已有库以设置中心为准；或直接在 `.env` 设 `PIKPAK_ENABLE_RING_BUFFER=false`），全局并发任务数 `1`（调低缓冲后 $\le 2$） | 若在 `1 GiB` 内存限制下维持默认 `50 MiB` 缓冲且开启 $\ge 2$ 路并发（叠加 FFmpeg / Tier 2 峰值），极易触发 cgroup OOM Kill |
| **标准 `2C2G` 实例（Compose 默认 `mem_limit: 1536m`）** | `PIKPAK_RING_BUFFER_MB=50`（默认），全局并发任务数 `1 ~ 2` | 兼顾跨洋高 RTT 抗抖动、双流零重复拉取与内存安全余量 |
| **大缓冲高吞吐档（`pikpak_ring_buffer_mb >= 128`）** | 容器 `mem_limit` 按 `250 MiB + (有效 pikpak_ring_buffer_mb + 64 MiB) × 并发任务数` 留足余量同步上调（该估算不含 VSSE Tier 2 非 AAC 旁路音轨提取约 `220~330 MiB/路` 的短时峰值，涉及非 AAC 并发转码时需额外预留） | 调大设置中心 `pikpak_ring_buffer_mb` 或并发度前，务必先确认容器 `mem_limit` 与宿主机空闲物理内存充足 |

---

## 2. 裸机直接部署 (Bare-Metal / Virtual Environment)

适用于已有 Python 环境的 VPS（如 Debian 12 / Ubuntu 22.04 / Rocky Linux 9）或本地开发机。

### 2.1 环境要求
- **操作系统**：Linux (推荐) 或 Windows 10/11
- **Python**：3.12+ (推荐使用 `uv` 自动管理 `.venv`)
- **Node.js**：24+ 与 pnpm 11+ (如需自行从源码重新编译前端)
- **FFmpeg（裸机部署按需安装）**：请使用 FFmpeg 8.1.3+ 和配套的 `ffprobe`，并将两者加入 `PATH`。fMP4 子卷切分需要 `noise` 位流过滤器，可用 `ffmpeg -hide_banner -bsfs` 确认列表中包含 `noise`。`fmp4_pipe_uploader.py` 的全能保底分卷切片与封面自适应抽帧依赖 FFmpeg。**官方 Docker 镜像（`Dockerfile` 第四阶段最终运行镜像）已内置预装静态编译的 `ffmpeg`/`ffprobe` 与 `pikpak` CLI 二进制，开箱即用无需额外修改**。

### 2.2 部署步骤

1. **同步 Python 虚拟环境**：
   ```bash
   # 依赖由 uv 管理 (pyproject.toml + uv.lock 为唯一真源), 自动创建 .venv
   uv sync --no-dev
   ```
2. **构建前端静态资源 (可选)**：
   ```bash
   cd frontend
   pnpm install
   pnpm run build
   cd ..
   ```
   构建产物将根据 `frontend/vite.config.js` 自动输出至根目录的 `static/` 目录，并由 FastAPI 托管静态路由。
3. **初始化配置并启动**：
   ```bash
   cp .env.example .env
   uv run --no-dev python run.py
   ```
   服务就绪后，默认监听在 `http://127.0.0.1:8500`。

   **升级已有裸机实例**：如果旧配置保留了 `HOST=0.0.0.0` 或 `HOST=::`，`API_KEY` 留空时连本机回环访问也会锁定。仅在本机使用时，将 `HOST` 改为 `127.0.0.1` 或 `::1`，并将 `CONSOLE_REQUIRE_API_KEY` 设为 `false`（若此前设置为 `true`）；要继续对外监听或使用公网反代则保持该开关为 `true` 并配置强随机 `API_KEY`。修改后重启服务。默认 Userbot 未准入时，部署者仍可先完成受保护的绑定。

---

## 3. 反向代理与 HTTPS 配置 (Caddy / Nginx)

由于 Telegram 会话密钥、Web 2FA 登录凭据在公网传输高度敏感，生产环境**必须挂载 HTTPS 反向代理**，同时配置正确的 IP 透传标头以支持防刷限流。

公网反代部署请在后端 `.env` 启用下列策略。官方 Compose 已显式启用，裸机后端可以继续绑定回环。

```ini
CONSOLE_REQUIRE_API_KEY=true
API_KEY=your_secure_password_here
```

启用后，该实例的所有入口均禁用本机豁免。即使同机反代漏传来源头，业务 API、媒体、WebSocket 和文档仍执行公网策略。`API_KEY` 留空时锁定业务，并保留受保护的首次绑定。`/docs` 和 `/redoc` 仅在本机直连模式开放，公网调用 `/openapi.json` 需带有效 `X-API-Key`。反代仍应透传 `X-Forwarded-For` 等来源头并配置 `TRUSTED_PROXIES`，供客户端 IP 识别和限流使用。

### 3.1 Caddy 示例 (推荐，自动签发 Let's Encrypt 证书)

```caddy
hub.yourdomain.com {
    encode gzip zstd

    # WebSocket 与 REST API 统一反向代理
    reverse_proxy 127.0.0.1:8500 {
        header_up X-Real-IP {remote_host}
        header_up X-Forwarded-For {remote_host}
        header_up X-Forwarded-Proto {scheme}
    }
}
```

### 3.2 Nginx 示例

```nginx
server {
    listen 80;
    server_name hub.yourdomain.com;
    return 301 https://$host$request_uri;
}

server {
    listen 443 ssl http2;
    server_name hub.yourdomain.com;

    ssl_certificate /etc/letsencrypt/live/hub.yourdomain.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/hub.yourdomain.com/privkey.pem;

    client_max_body_size 500M;

    location / {
        proxy_pass http://127.0.0.1:8500;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;

        # WebSocket 协议升级支持
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";

        # 针对长连接与大文件传输调整超时
        proxy_read_timeout 3600s;
        proxy_send_timeout 3600s;
    }
}
```

---

## 4. 容器安全隔离、命名卷备份与跨机迁移

### 4.1 非 Root 安全容器与命名卷 (`Named Volume`) 设计
- **DevSecOps 权限隔离**：运行镜像基于 DHI Distroless (`dhi.io/python:3.12-alpine3.24`)，默认以非特权用户 `nonroot`（`UID/GID = 65532`）运行，无 shell / 包管理器，应用代码对运行期只读，并启用 `no-new-privileges:true`；
- **为何推荐命名卷而非宿主机路径直挂**：在 Linux / WSL2 下直接挂载 `./data:/app/data` 会继承宿主机 UID（通常为 `1000` 或 `0`），导致容器内 `UID 65532` 写入报 `PermissionError`。采用命名卷（`tg-media-hub_data:/app/data`）可由 Docker 自动初始化属主权限，且在 WSL2 下直接驻留于 Linux `ext4` 虚拟磁盘，避免跨 NTFS 边界的 SQLite I/O 损耗；若从早期 `appuser`（`UID 10001`）镜像升级，停机后分别执行 `docker run --rm -v tg-media-hub_data:/data alpine chown -R 65532:65532 /data` 与 `docker run --rm -v tg-media-hub_downloads:/downloads alpine chown -R 65532:65532 /downloads` 即可完成一次性属主迁移（升级与回滚指引见第 5.1 节）；
- **持久化目录矩阵**：

| 挂载卷 / 宿主机路径 | 容器内路径 | 描述 | 备份建议 |
| :--- | :--- | :--- | :--- |
| `tg-media-hub_data` (`./data`) | `/app/data` | 核心数据库 `tg_service.db`、所有 `.session` 会话、`.pikpak` 凭证与日志 | 每日定点增量或快照打包备份 |
| `data/upload_meta` | `/app/data/upload_meta` | 分块上传断点记录沙箱（2 小时 TTL） | 崩溃自愈目录，无需长期归档 |
| `tg-media-hub_downloads` (`./downloads`) | `/app/downloads` | 受限频道下载与本地转存媒体文件 | 按业务存储空间规划挂载高速磁盘 |

> [!WARNING]
> SQLite 会话与 `.session` 凭证具有最高账号权限。系统启动时会自动将 `data/` 下所有 `.session` 加固为 `0600` 权限，严禁赋予外部不可信用户读取权限。

### 4.2 数据卷冷备份与跨机恢复

先等待在途任务停稳，并停止所有写入该卷的服务。以下 Bash 命令在仓库同级创建私有备份目录。数据卷包含数据库、账号会话及网盘凭据；下载媒体在另一个卷，按需单独备份。

```bash
(
  set -eu
  umask 077
  backup_dir="$(cd .. && pwd)/tg-media-hub-backups"
  mkdir -p "$backup_dir"
  archive="$(mktemp "$backup_dir/.pending.XXXXXXXX")"
  docker compose stop tg-media-hub
  trap 'docker compose start tg-media-hub' EXIT
  docker run --rm -v tg-media-hub_data:/data:ro alpine tar czf - -C /data . > "$archive"
  mv "$archive" "$backup_dir/tg_media_hub_backup_$(date +%Y%m%d_%H%M%S).tar.gz"
)
```

若恢复后还要降级，请先阅读第 5 节的降级核验要求，跳过下方最后的启动命令。

迁移时先停止源机服务，再把选定的归档安全传输至目标机。在目标机部署目录执行下面的命令，填写一个具体归档路径。恢复仅适用于空数据卷；恢复失败时保留现场，检查归档后再启动。

```bash
(
  set -eu
  archive=/path/to/tg_media_hub_backup_YYYYMMDD_HHMMSS.tar.gz
  test -f "$archive"
  docker compose stop tg-media-hub
  docker volume create tg-media-hub_data
  docker run --rm -i -v tg-media-hub_data:/data alpine sh -ec '
    test -z "$(ls -A /data)"
    tar xzf - -C /data
    # DHI 新版运行用户为 65532:65532；若恢复给早期 appuser 旧版镜像，请改为 10001:10001
    chown -R 65532:65532 /data
  ' < "$archive"
  docker compose up -d
)
```

---

## 5. 代码平滑升级、动态热扩容与优雅停机

### 5.1 代码热更新与镜像版本管理
1. **保留回滚镜像后升级**：先完成第 4 节冷备份，再记录当前容器的镜像。用同一个 Compose 项目和配置执行以下命令。保留现有 `.env`；若本地修改与上游冲突，先合并配置再继续。
   ```bash
   (
     set -eu
     container=$(docker compose ps -aq tg-media-hub)
     test -n "$container"
     old_image=$(docker inspect --format '{{.Image}}' "$container")
     rollback_image="tg-media-hub-rollback:$(date -u +%Y%m%dT%H%M%SZ)"
     docker image tag "$old_image" "$rollback_image"
     printf '回滚镜像：%s\n' "$rollback_image"

     git pull --ff-only
     # 如需从源码重建，先执行 docker login dhi.io 认证，再改为执行 docker compose up -d --build --wait --wait-timeout 180。
     compose_image=$(docker compose config --images tg-media-hub)
     docker pull --platform linux/amd64 "$compose_image"
     # 若当前运行的是早期 appuser (UID 10001) 旧版镜像，在拉起新版前需先停机并一次性迁移两个命名卷属主：
     #   docker compose stop tg-media-hub
     #   docker run --rm -v tg-media-hub_data:/data alpine chown -R 65532:65532 /data
     #   docker run --rm -v tg-media-hub_downloads:/downloads alpine chown -R 65532:65532 /downloads
     docker compose up -d --no-build --pull never --wait --wait-timeout 180
   )
   ```
   确认新容器健康、控制台和必要的业务检查通过后，再运行 `docker image prune -f`。保留输出的回滚标签。

   **降级前先确认旧镜像与当前数据兼容**。对于未结算的 PikPak fMP4 计划，旧镜像须支持存量布局、顺读校验和待切分主卷的盲切边界校正。例如 `7bdc603` 支持 v2 布局，但会跳过已记录 `needs_cut=true` 的主卷尚未完成的边界校正。v1 二分和 v2 多子卷计划均可能受影响。先在当前版本关闭相关开关并完成这些计划的结算，再降级。若无法确认结算，保留数据库、回执和源文件，暂停降级。

   恢复冷备份会丢失备份之后的本地回执，Telegram 上已发出的消息仍会保留。若升级后有新交付，请先保存当前数据库并核对这些回执，避免重复发送。

   **如需恢复冷备份，必须重新核验恢复后的数据库**。当前库已结算，备份中仍可能保留未完成的计划。在覆盖 Compose 镜像标签和切换卷属主之前，按以下顺序操作。

   1. 保留可运行的当前镜像、当前数据库和全部回执。按第 4.2 节恢复到空数据卷，先保留当前镜像需要的属主（UID 65532），跳过该节最后的 `docker compose up -d`。
   2. 停机核对恢复库中的排队任务、持久化自动恢复设置和备份之后的实际交付。先确认恢复任务不会重复发送或清理源文件。若无法核对，不要启动服务。
   3. 用当前版本加载恢复库，保留原发送账号和源文件，逐项处理未结算计划。确认 v1、v2 均无待处理的 `needs_cut=true` 主卷，盲切边界已校正，所有交付回执均已核对并结算。无法确认时停止降级，保留数据库、回执、源文件和当前镜像。
   4. 核验通过后停止当前服务。仅在此时才可按目标版本切换卷属主并替换镜像标签。若回退到早期 `appuser` 镜像（UID 10001），按下方注释调整两个卷的属主。

   ```bash
   (
     set -eu
     rollback_image=tg-media-hub-rollback:YYYYMMDDTHHMMSSZ
     compose_image=$(docker compose config --images tg-media-hub)
     # 若回滚目标是早期 appuser (UID 10001) 镜像且已迁移过卷属主，先取消下面三行注释：
     # docker compose stop tg-media-hub
     # docker run --rm -v tg-media-hub_data:/data alpine chown -R 10001:10001 /data
     # docker run --rm -v tg-media-hub_downloads:/downloads alpine chown -R 10001:10001 /downloads
     docker image tag "$rollback_image" "$compose_image"
     docker compose up -d --no-build --pull never --wait --wait-timeout 180
   )
   ```
2. **重置数据库和账号会话**：如曾启用[私有暂存](#私有暂存)，即使现已关闭，也要先在设置页检查全部记录（含孤儿记录）。先处理未决交付并回收暂存，或保留含原账本和账号会话的可恢复冷备份，确认恢复方案和原频道权限。重置不会删除 Telegram 上的视频，新数据库无法接管旧记录。验证冷备份后执行 `docker compose down`，仅删除 `docker volume rm tg-media-hub_data`，然后执行 `docker compose up -d`。重新启动后需要重新绑定账号。
3. **清空已下载媒体**：停止并移除容器后，只有在明确要永久删除全部下载文件时才执行 `docker volume rm tg-media-hub_downloads`。普通升级保留两个卷。

直接使用 ASGI 服务器启动 `app.main:app` 时，应用也会在启动阶段校验 Telegram 凭证并锁定数据目录。停机时，应用完成清理后再释放锁。

### 5.2 Web 控制台动态增删 Bot 的零停机热生效
连接池 `ClientManager` 具备内存状态与 SQLite `tg_bots` 表的实时双向绑定：
- 在控制台【账号与 Bot】点击【添加 Bot】后，后端即时完成 `TelegramBotClient` 实例化、`connect()` 握手与 `get_me()` 校验，自动挂载入内存轮询队列；
- 删除 Bot 时先优雅断开连接并移出轮询池，在途任务自动平滑转移至备用 Bot 或 Userbot，**全程无需重启 Docker 容器**。

### 5.3 四段式优雅退出与容器停止超时 (`stop_grace_period`)
系统在收到 `SIGINT`/`SIGTERM` 时按严格顺序收割：
1. 向活跃任务发出让位安全暂停（`paused`）通知并保留断点；
2. 调度器收割存活任务协程（预算 `GRACEFUL_STOP_TIMEOUT` 默认 10s，加 5s 兜底 cancel）；
3. 等待专用 DB 写线程池（`drain_db_write_pool`）最多 3 秒。超时后取消尚未开始的写入，再等待在途写入；
4. 执行最终 SQLite WAL 检查点刷盘并断开所有客户端。

`docker-compose.yml` 已配置 `stop_grace_period: 30s`（大于 Uvicorn 优雅停机预算 18s），避免 Docker 默认 10 秒 `SIGKILL` 腰斩 WAL 刷盘。若使用 `docker stop` 手动停止容器，请指定 `-t 30`：
```bash
docker stop -t 30 tg-media-hub
```

## 私有暂存

生产默认保持 `PIKPAK_FMP4_STAGING=false`（`#105` 最终结论：仅作显式可选能力，不默认启用；私有位置必须由运维人员显式配置）。获准启用时，运维人员须同时设置 `PIKPAK_FMP4_STAGING=true`、`PIKPAK_FMP4_STAGE_SENDER`（实际发送账号的 Telegram 正整数用户 ID）和 `PIKPAK_FMP4_STAGE_CHANNEL`（专用私有广播频道的 `-100` 加 10 位数字）。启用时任一 ID 为空或格式错误都会阻止启动。启动校验只检查格式，实际账号和频道权限在运行时核验。Compose 从 `.env` 读取，变更后重新创建容器。仅允许指定用户拥有频道或同时有发帖和删除权。必须可回读，不能有公开用户名、关联讨论组、内容保护，不能与目标或中转共用。使用最小成员范围，所有频道成员都能看见额外留存的视频，原文件名也可能可见。

- 等待相邻卷时，每个文件最多为 8 个已验证子卷建立暂存记录。直接交付不增加消息。新建时检查已配置中转频道的身份，邀请链接仅核验身份，不会自动加入。未配置中转时可继续；已配置但无法确认频道身份或与暂存频道相同时不发帖。已有记录的恢复不依赖当前中转配置。回读、核对和回收始终绑定原账号和频道，切换配置、取消发布或禁用新建均不撤帖。保留原账号、数据库和频道权限，使用同版本继续恢复。
- 在任务抽屉或「应用设置 → PikPak 搬运」查看暂存时长、未交付依赖和回收积压。七天后提示超期，不按时间自动删除。回执未明时先「核对原消息」，必要时填写原暂存消息 ID。未确认依赖全部交付或尚未保存原消息 ID 时，严禁手动删除。缺少发送映射时，先在原消息仍存在时核对并保存来源。所有依赖交付后，面板会显示需要人工处理的消息 ID。管理员须在原频道确认该消息确由本系统创建，手动移除后点「核验副本已移除」。此操作只核验缺失，不发出删除请求。无法确认时保留消息。
- 发送结果未知且没有消息 ID 时，先停止任务并核查原频道完整记录。仅在确认从未发出时点「确认未发出」。服务端会再次核对原账号和原频道，检查最近 100 条消息，按唯一标记搜索原频道历史，再检查账本。发现候选、搜索失败、已有映射或目标未决时拒绝解除。搜索无结果仍需人工确认。解除后重试任务会复用原媒体，引用过期时手动「只补缺卷」。不会重新暂存或自动删除未知消息。保留原意图以接收迟到回执，交付后如收到映射会重新进入核对列表。权限或内容异常先人工核对，切勿通过更换频道接管旧记录。
- 若提示「暂存回执冲突」，先核查原频道完整记录。找到原消息时在「处理回执冲突」旁填写要保留的消息 ID，选择「核对并保留」。只有全部候选消息都不存在时才留空并选择「确认全部不存在」。服务端会用原账号检索标记、逐条回读并检查身份。回执有变化时请刷新后重新核对。权限、保护或内容异常时保留记录，不要强行删除。冲突处理本身不删帖。
- 若存在多条匹配副本，所有依赖交付后逐条处理。有原始映射的副本点「仅回收暂存」，其余按上面的人工步骤处理。只有发送映射和回读结果一致才允许应用删除。未取得原始映射或经过冲突处置的记录结案后保留内部索引，迟到的不同映射会重新进入核对列表。保留原数据库及账号备份。
- 在「Userbot 账号管理 → 暂存管理」查看积压。待交付、待回收或冲突记录会阻止删除原账号，即使任务已结算或记录已脱离任务。已确认全部依赖且没有发送映射的 `released` 记录、无冲突的 `archived` 记录只保留索引，不阻止删除。删除前会等待已接收的回执写入并复查。若仍可能收到迟到回执，建议停用并保留原账号与会话，删除后可能无法核对新出现的冲突。
- 目标拒绝刷新后的引用时，先普通重试以复用现有媒体。仅当目标明确拒绝当前刷新后的引用时，在已停止任务的详情中核对卷号，点「暂存卷转为缺卷」。系统会重新检查原消息和回执。未决交付、来源保护、权限丢失或映射冲突需先核对。标记本身不发帖、不重传。任务失败后点「只补缺卷」，仅重传缺口，已确认的相邻卷不受影响。替代卷交付前仍保留原暂存和回收义务。
- 目标全部确认后点「仅回收暂存」。失败可重试，不会重发视频或重做结算。记录未处理前无法删除关联任务，批量清空会跳过。设置页包含脱离任务的记录，已确认的仍可单独回收。未确认的孤儿保留证据，先从备份恢复任务和原账本，核对目标后再处理。请勿手工清空数据库内部记录。

开发测试另用 `uv sync` 和 `uv run pytest`。正式部署不加载 [测试模板](../../tests/e2e_live/.env.example)。如需独立实例，可在进程环境指定 `TG_RUNTIME_DIR`，此时须显式提供凭据，跳过仓库 .env。
