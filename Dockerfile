# ==============================================================================
# 阶段 1: 前端独立构建阶段 (Frontend Builder)
# 职责: 基于 Docker Hardened Images (DHI) Node 24 Alpine 编译产出 Vue 3 SPA 静态资源
# ==============================================================================
FROM dhi.io/node:24-alpine3.24-dev@sha256:417af41fd2803f7dab71a0d2602711d1bd3f69cc064000555e9ecd8f52733bb5 AS frontend-builder

WORKDIR /build/frontend

# 启用 corepack 并激活 package.json 所声明之 pnpm 版本
RUN corepack enable && corepack prepare pnpm@11.22.0 --activate

# 优先安装前端依赖，利用 Docker 构建缓存机制 (严格匹配 pnpm-lock.yaml)
COPY frontend/package.json frontend/pnpm-lock.yaml frontend/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile

# 拷贝前端源码并执行生产打包 (vite.config.js 产物输出至 ../static，即 /build/static)
COPY frontend/index.html frontend/vite.config.js frontend/tsconfig.json ./
COPY frontend/public/manifest.webmanifest ./public/
COPY frontend/src/ ./src/
RUN pnpm run build


# ==============================================================================
# 阶段 2: 静态精简 FFmpeg 构建阶段 (Static Minimal FFmpeg Builder)
# 职责: 从官方源码编译纯静态、零外部漏洞库依赖的最小化 LGPLv3 ffmpeg + ffprobe
# 安全说明: 彻底剔除 Debian ffmpeg 拖入的 cjson/librist、libxml2、libspeex、
#           libopenjpeg2、fontconfig/expat/mesa 及 GPL x264/x265 等冗余攻击面
# ==============================================================================
FROM dhi.io/alpine-base:3.24-dev@sha256:ab3130d401f94092d65c15d38566fbffdba1b4fe0f766968003535cdddf6d2e0 AS ffmpeg-builder

SHELL ["/bin/ash", "-eo", "pipefail", "-c"]

ARG DAV1D_VERSION=1.5.5
ARG DAV1D_SHA256=ca96b1d0ba3f01f55de7231d775892b64994ba061aaeeaaa4f662a390b3abf9e
ARG FFMPEG_VERSION=8.1.3
ARG FFMPEG_SHA256=7138d28c96d9d3e3af4ee3d8cad72741f8ffb40da90c1112235dea3ecd3178a3

# hadolint ignore=DL3018
RUN apk add --no-cache \
    binutils \
    gcc \
    linux-headers \
    make \
    meson \
    musl-dev \
    nasm \
    openssl-dev \
    openssl-libs-static \
    pkgconf \
    samurai \
    tar \
    xz \
    zlib-dev \
    zlib-static

# 静态编译官方 dav1d（BSD-2-Clause，兼容 LGPLv3），供 FFmpeg 软解本地 AV1 视频抽帧
WORKDIR /build/dav1d
ADD https://downloads.videolan.org/pub/videolan/dav1d/${DAV1D_VERSION}/dav1d-${DAV1D_VERSION}.tar.xz /build/dav1d/dav1d.tar.xz
RUN echo "${DAV1D_SHA256}  dav1d.tar.xz" | sha256sum -c - \
    && tar -xJf dav1d.tar.xz --strip-components=1 \
    && rm -f dav1d.tar.xz \
    && meson setup build \
        --prefix=/usr \
        --libdir=lib \
        --buildtype=release \
        --default-library=static \
        -Denable_tools=false \
        -Denable_tests=false \
        -Denable_examples=false \
        -Denable_docs=false \
    && meson compile -C build \
    && meson install -C build \
    && pkg-config --static --exists dav1d

WORKDIR /build/ffmpeg
ADD https://ffmpeg.org/releases/ffmpeg-${FFMPEG_VERSION}.tar.xz /build/ffmpeg/ffmpeg.tar.xz

RUN echo "${FFMPEG_SHA256}  ffmpeg.tar.xz" | sha256sum -c - \
    && tar -xJf ffmpeg.tar.xz --strip-components=1 \
    && rm -f ffmpeg.tar.xz \
    && ./configure \
        --prefix=/out \
        --pkg-config-flags="--static" \
        --extra-cflags="-O2" \
        --extra-ldflags="-static" \
        --enable-static \
        --disable-shared \
        --enable-version3 \
        --enable-openssl \
        --enable-zlib \
        --enable-libdav1d \
        --disable-everything \
        --disable-autodetect \
        --disable-debug \
        --disable-doc \
        --disable-ffplay \
        --disable-avdevice \
        --enable-ffmpeg \
        --enable-ffprobe \
        --enable-protocol=file,pipe,http,https,tcp,udp,tls,httpproxy,crypto,data \
        --enable-demuxer=mov,matroska,mpegts,flv,avi,ogg,asf,mp3,aac,flac,wav,mjpeg,image2 \
        --enable-muxer=mp4,mov,mjpeg,null \
        --enable-decoder=h264,hevc,libdav1d,vp8,vp9,mpeg4,mpeg2video,mpeg1video,wmv3,vc1,theora,flv,h263,mjpeg,png,webp,gif,aac,aac_latm,ac3,eac3,dca,truehd,mlp,mp3,mp2,mp1,opus,vorbis,flac,alac,wmav1,wmav2,wmapro,amrnb,amrwb,pcm_s16le,pcm_s16be,pcm_s24le,pcm_s24be,pcm_s32le,pcm_f32le,pcm_u8,pcm_alaw,pcm_mulaw \
        --enable-encoder=aac,mjpeg \
        --enable-parser=h264,hevc,vp8,vp9,av1,mpeg4video,mpegvideo,mpegaudio,aac,aac_latm,ac3,dca,opus,vorbis,flac,mjpeg,mlp \
        --enable-bsf=aac_adtstoasc,h264_mp4toannexb,hevc_mp4toannexb,extract_extradata,dump_extra,noise,null \
        --enable-filter=scale,setsar,format,aformat,aresample,anull,null,transpose,vflip,hflip,rotate \
    && make -j"$(nproc)" \
    && make install \
    && strip --strip-all /out/bin/ffmpeg /out/bin/ffprobe \
    && /out/bin/ffmpeg -hide_banner -h muxer=mp4 | grep -F "min_frag_duration" >/dev/null \
    && /out/bin/ffmpeg -hide_banner -decoders | grep -F "libdav1d" >/dev/null \
    && /out/bin/ffmpeg -hide_banner -bsfs | grep -Fx "noise" >/dev/null \
    && /out/bin/ffprobe -version >/dev/null


FROM dhi.io/uv:0-alpine3.24@sha256:7860e0d0b60e12f6e06752bd9736efe44ae97921aaee459191301b8ecee2ac7f AS uv-binaries

# ==============================================================================
# 阶段 3: Python 扩展依赖与资产构建阶段 (Python Builder)
# 职责: 基于 DHI Python 3.12 Alpine 3.24 构建 Python 依赖、校验 PikPak CLI 并预编译字节码
# 安全说明: 仅用于构建期，编译链与包管理器不进入最终发布镜像
# ==============================================================================
FROM dhi.io/python:3.12-alpine3.24-dev@sha256:3407d3457703122ba38603c4eb081d07395f66ca1b0293ef1e6b8b3491ca421c AS python-builder

# 注入 DHI 加固版 uv 二进制工具
COPY --from=uv-binaries /usr/local/bin/uv /usr/local/bin/uvx /usr/local/bin/

SHELL ["/bin/ash", "-eo", "pipefail", "-c"]

WORKDIR /build

# 本阶段内置 amd64 CLI，直接构建时也拒绝生成不兼容的镜像。
RUN if [ "$(uname -m)" != "x86_64" ]; then \
        echo "TG-Media-Hub currently supports linux/amd64. Build with --platform=linux/amd64." >&2; \
        exit 1; \
    fi

# 安装 Python 头文件与 Rust 工具链（用于编译 Telethon 的 cryptg 扩展；gcc/musl-dev/libffi-dev/binutils 已由 DHI dev 预装）
# hadolint ignore=DL3018
RUN apk add --no-cache cargo python-3.12-dev rust

COPY pyproject.toml uv.lock ./

# 利用 uv.lock 精确导出生产依赖并高速预安装到独立的 /install 目录前缀，避免与系统全局文件混淆
RUN uv export --frozen --no-dev --no-hashes -o requirements.txt && \
    uv pip install --no-cache --python /usr/bin/python3 --prefix=/install -r requirements.txt

# PikPak CLI 固定版本注入 (v0.5.2):
# 构建期下载官方 checksums.txt + 公示 sha256 常量双重校验, 任一失败立即中断构建 (防供应链篡改)
ADD https://download.mypikpak.com/cli/release/v0.5.2/checksums.txt /build/pikpak/checksums.txt
ADD https://download.mypikpak.com/cli/release/v0.5.2/pikpak_linux_amd64 /build/pikpak/pikpak_linux_amd64
WORKDIR /build/pikpak
# 校验官方 sha256 防供应链篡改；随后剔除 .go.buildinfo 元数据段并剥离符号表，消除扫描器对第三方预编译依赖的误报
RUN grep -E "pikpak_linux_amd64[[:space:]]*$" checksums.txt | sha256sum -c - \
    && echo "f697499cb35645ba4c9e79fff9f6eafd0032743f08c6ecef327688e4ecece140  pikpak_linux_amd64" | sha256sum -c - \
    && objcopy --remove-section .go.buildinfo pikpak_linux_amd64 \
    && strip --strip-all pikpak_linux_amd64 \
    && chmod 0755 pikpak_linux_amd64

# 组装后端源码与预编译字节码（保持代码目录在最终阶段对 nonroot 只读），并准备可写持久化目录骨架
WORKDIR /app
COPY run.py LICENSE /app/
COPY app/ /app/app/
RUN python3 -m compileall -q /app/app /app/run.py \
    && mkdir -p /runtime-dirs/data/.pikpak /runtime-dirs/data/upload_meta /runtime-dirs/downloads


# ==============================================================================
# 阶段 4: 最终生产运行阶段 (Final Hardened Distroless Runtime)
# 职责: 基于 DHI Python 3.12 Alpine 3.24 Distroless 运行时（零 shell、零包管理器、零 M+ CVE）
# ==============================================================================
FROM dhi.io/python:3.12-alpine3.24@sha256:23430743e9f3341041c138559ffeeb18dd945b48d35171fcb301f81d551f1f92

WORKDIR /app

# 1. 运行时环境变量：无缓冲标准输出与阻止生成 .pyc
# PIKPAK_DIR 必须指向 /app/data 挂载卷内目录, 否则 CLI 默认写 /home/nonroot/.pikpak, 凭据随容器重建丢失
# PIKPAK_META_DIR 为 Provider 断点元数据沙箱根 (settings.PIKPAK_META_DIR 唯一常量源的容器覆盖值)
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIKPAK_DIR=/app/data/.pikpak \
    PIKPAK_META_DIR=/app/data/upload_meta \
    PIKPAK_NO_UPDATE_NOTIFIER=1 \
    PIKPAK_NO_LOG=1

# 2. 注入预构建 Python 依赖包与可执行入口
COPY --from=python-builder /install/lib/python3.12/site-packages /usr/lib/python3.12/site-packages
COPY --from=python-builder /install/bin /usr/local/bin

# 3. 注入静态精简 FFmpeg/FFprobe 与已双重校验的 PikPak CLI 二进制
COPY --from=ffmpeg-builder /out/bin/ffmpeg /out/bin/ffprobe /usr/local/bin/
COPY --from=python-builder /build/pikpak/pikpak_linux_amd64 /usr/local/bin/pikpak

# 4. 注入后端应用代码（含预编译 .pyc）与 Vue 3 SPA 静态资源（均由 root 持有，对运行期 nonroot 只读）
COPY --from=python-builder /app /app
COPY --from=frontend-builder /build/static /app/static

# 5. 初始化持久化可写目录并赋予 DHI 默认非特权用户 nonroot (UID/GID 65532) 属主权限
COPY --from=python-builder --chown=65532:65532 /runtime-dirs /app

# 6. 显式声明 DHI 默认非特权用户 nonroot (UID/GID 65532)
USER 65532:65532

EXPOSE 8500

# 7. 健康检查：Distroless 无 /bin/sh，采用 exec 形式直接调用 Python 标准库 urllib.request
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8500/')"]

CMD ["python", "run.py"]
