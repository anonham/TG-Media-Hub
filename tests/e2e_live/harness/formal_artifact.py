"""Formal candidate artifact verification helpers for #105 (clean --no-dev venv & Docker image).

Lives strictly under ``tests/e2e_live/harness/`` and is never imported by ``app/``.
Allows Track 1 acceptance to run an uninstrumented production artifact:
1. Clean ``--no-dev`` source runtime (zero dev/test packages, launched via ``run.py`` + ``TG_RUNTIME_DIR``), or
2. Verified Docker candidate image (audited layer-by-layer by ``scripts/check_production.py --image-tar``,
   bound to loopback, polling real container RSS via ``docker stats``).
"""

from __future__ import annotations

import json
import os
import re
import secrets
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, suppress
from pathlib import Path

from . import env_gate, evidence, scratch_env, server_proc

# Only the image UID can reliably open WAL/SHM files after the service sets mode 0600.
# Keep the SQL and parameters off the command line. No service imports, copied DB or HTTP test routes.
_READ_SERVICE_DB = """
import json, sqlite3, sys
from contextlib import closing
sql, params = json.load(sys.stdin)
with closing(sqlite3.connect("file:/app/data/tg_service.db?mode=ro", uri=True, timeout=15)) as db:
    db.execute("PRAGMA query_only = 1")
    print(json.dumps(db.execute(sql, params).fetchall()))
"""

_PROBE_NO_DEV = (
    "import importlib.util, sys; "
    "bad = [p for p in ('pytest', 'playwright', 'httpx', 'tests') "
    "if importlib.util.find_spec(p) is not None]; "
    "assert not bad, f'Forbidden dev/test modules present: {bad}'; "
    "print(sys.version.split()[0])"
)
_SIZE_UNIT = {
    "b": 1,
    "kib": 1024,
    "kb": 1000,
    "mib": 1024**2,
    "mb": 1000**2,
    "gib": 1024**3,
    "gb": 1000**3,
}


def parse_docker_mem_bytes(usage_str: str) -> int | None:
    """Parse the left-hand side of ``docker stats`` MemUsage (e.g. '196.5MiB / 1.5GiB')."""
    head = (usage_str or "").split("/", 1)[0].strip()
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*([a-zA-Z]+)", head)
    if not match:
        return None
    scale = _SIZE_UNIT.get(match.group(2).lower())
    if scale is None:
        return None
    return round(float(match.group(1)) * scale)


def venv_python_path(venv_dir: Path) -> Path:
    return venv_dir / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")


def verify_nodev_python(python_exe: Path) -> str:
    """Prove the candidate interpreter cannot import pytest, playwright, httpx, tests, or e2e_compare."""
    res = subprocess.run(
        [str(python_exe), "-I", "-c", _PROBE_NO_DEV],
        cwd=str(env_gate.REPO_ROOT),
        env=env_gate.isolated_env(),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"No-dev interpreter check failed: {res.stderr.strip()}")
    prod = subprocess.run(
        [str(python_exe), str(env_gate.REPO_ROOT / "scripts/check_production.py")],
        cwd=str(env_gate.REPO_ROOT),
        env=env_gate.isolated_env(),
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    if prod.returncode != 0:
        raise RuntimeError(f"No-dev check_production.py failed: {prod.stderr.strip()}")
    return res.stdout.strip()


def prepare_nodev_venv(venv_dir: Path, *, repo_root: Path | None = None) -> tuple[Path, str]:
    """Exact sync also removes extraneous packages from a previously used venv."""
    root = repo_root or env_gate.REPO_ROOT
    if venv_dir.resolve() != venv_dir.absolute():
        raise ValueError("Unsafe production venv path")
    venv_dir.parent.mkdir(parents=True, exist_ok=True)
    env = {**env_gate.isolated_env(), "UV_PROJECT_ENVIRONMENT": str(venv_dir.absolute())}
    for key in ("UV_OFFLINE", "UV_CACHE_DIR"):
        if key in os.environ:
            env[key] = os.environ[key]
    subprocess.run(
        ["uv", "sync", "--frozen", "--no-dev", "--python", "3.12"],
        cwd=str(root),
        env=env,
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )
    py = venv_python_path(venv_dir)
    version = verify_nodev_python(py)
    return py, version


def _local_docker_env() -> dict[str, str]:
    """Pin one local daemon for creation, polling and removal, even if the active context changes."""
    host = os.environ.get("DOCKER_HOST", "")
    if not host or os.environ.get("DOCKER_CONTEXT"):
        host = subprocess.run(
            ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
            check=True,
            capture_output=True,
            text=True,
            timeout=15,
        ).stdout.strip()
    if not host.startswith(("unix:///", "npipe:////./pipe/")):
        raise RuntimeError("Docker acceptance requires a local Unix socket or Windows named pipe")
    env = env_gate.isolated_env()
    for key in ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "DOCKER_CONFIG"):
        if key in os.environ:
            env[key] = os.environ[key]
    env["DOCKER_HOST"] = host
    return env


def _daemon_id(cli_env: dict[str, str]) -> str:
    daemon_id = subprocess.run(
        ["docker", "info", "--format", "{{.ID}}"],
        env=cli_env,
        check=True,
        text=True,
        capture_output=True,
        timeout=15,
    ).stdout.strip()
    if not re.fullmatch(r"[A-Za-z0-9:-]{1,128}", daemon_id):
        raise RuntimeError("Missing or invalid local Docker daemon ID")
    return daemon_id


def inspect_docker_image_digest(image_ref: str, *, cli_env: dict[str, str] | None = None) -> str:
    """Read immutable image ID/digest from local Docker daemon (never pulls)."""
    if not image_ref or image_ref.startswith("-"):
        raise ValueError("Invalid Docker image reference")
    res = subprocess.run(
        ["docker", "image", "inspect", image_ref, "--format", "{{json .Id}}"],
        env=cli_env or _local_docker_env(),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"Docker image not found locally: {image_ref}")
    digest = json.loads(res.stdout.strip())
    if not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise RuntimeError("Unexpected Docker image digest")
    return digest


def verify_docker_image_archive(image_ref: str, tar_dest: Path) -> str:
    """Export image via ``docker save`` and validate all layers using ``scripts/check_production.py``."""
    cli_env = _local_docker_env()
    digest = inspect_docker_image_digest(image_ref, cli_env=cli_env)
    tar_dest.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["docker", "save", "-o", str(tar_dest), digest],
        env=cli_env,
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )
    from scripts.check_production import check_image

    check_image(tar_dest)
    return digest


def sample_container_rss_bytes(container_name: str, *, cli_env: dict[str, str] | None = None) -> int | None:
    """Single non-blocking ``docker stats --no-stream`` sample returning container RSS in bytes."""
    res = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", container_name],
        env=cli_env or _local_docker_env(),
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    if res.returncode != 0:
        return None
    return parse_docker_mem_bytes(res.stdout.strip())


def _grant_runtime_access(data_dir: Path, host_uid: int) -> None:
    """Grant initial runtime access. SQLite may subsequently restrict its sidecars to the image UID."""
    for path in (data_dir, *data_dir.rglob("*")):
        if path.is_symlink() or not (path.is_dir() or (path.is_file() and path.stat().st_nlink == 1)):
            raise ValueError("Unsafe entry in private Docker scratch")
        if host_uid == 65532:
            path.chmod(0o700 if path.is_dir() else 0o600)
            continue
        access = "rwx" if path.is_dir() else "rw-"
        acl = f"u::{access},u:65532:{access},g::---,m::{access},o::---"
        if path.is_dir():
            acl += f",d:u::rwx,d:u:{host_uid}:rwx,d:u:65532:rwx,d:g::---,d:m::rwx,d:o::---"
        try:
            subprocess.run(["setfacl", "--set", acl, "--", str(path)], check=True, capture_output=True, timeout=10)
        except (OSError, subprocess.SubprocessError) as exc:
            raise RuntimeError(
                "Docker scratch requires POSIX ACLs and setfacl, or run the harness as UID 65532"
            ) from exc


def _prepare_mount(data_dir: Path, cli_env: dict[str, str]) -> None:
    # The outer 0700 directory (or private Windows ACL) stays inaccessible to the container.
    evidence.check_directory(data_dir.parent)
    evidence.check_directory(data_dir)
    if data_dir.name != "runtime" or any(data_dir.glob("reader.session*")) or "," in str(data_dir):
        raise RuntimeError("Docker needs a dedicated runtime directory without the reader session or commas")
    if os.name == "nt":
        # Docker Desktop maps the Windows user's private bind mount. wait_ready also
        # checks the host sees the sender row written by the unmodified image.
        return
    if not sys.platform.startswith("linux"):
        raise RuntimeError("Docker acceptance supports native Linux and Windows Docker Desktop bind mounts")
    security = subprocess.run(
        ["docker", "info", "--format", "{{json .SecurityOptions}}"],
        env=cli_env,
        check=True,
        text=True,
        capture_output=True,
        timeout=15,
    ).stdout
    if "userns" in security or "rootless" in security:
        raise RuntimeError("Docker acceptance requires native UID mapping without rootless or userns remapping")
    _grant_runtime_access(data_dir, os.geteuid())


class DockerCandidateServer:
    """Run an unmodified, verified production candidate Docker image on loopback for Track 1 acceptance."""

    def __init__(
        self,
        image_ref: str,
        image_digest: str,
        data_dir: Path,
        port: int,
        host: str,
        *,
        feature_flags: dict[str, str],
        domain: str = "batch",
        container_name: str = "",
    ) -> None:
        address = env_gate.loopback_address(host)
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest):
            raise ValueError("A verified image ID is required")
        self.image_ref = image_ref
        self.image_digest = image_digest
        self.data_dir = data_dir.resolve()
        self.port = port
        self.host = str(address)
        self.domain = domain
        self.feature_flags = dict(feature_flags)
        token = secrets.token_hex(16)
        self.container_name = container_name or f"tg_hub_e2e_{token}"
        self._owner = f"tg-media-hub.e2e={token}"
        self._container_id = ""
        self._cli_env: dict[str, str] = {}
        self._daemon = ""
        self._cleanup_pending = False
        self._marker = self.data_dir.parent / scratch_env.DOCKER_PENDING
        self.headers: dict[str, str] = {}
        url_host = f"[{self.host}]" if address.version == 6 else self.host
        self.base_url = f"http://{url_host}:{port}"
        self.log_path = self.data_dir.parent / "server_stdout.log"
        self.child_env_snapshot: dict[str, str] | None = None
        self.peak_rss_bytes: int = 0
        self._running = False

    def _check_daemon(self) -> None:
        if _daemon_id(self._cli_env) != self._daemon:
            raise RuntimeError("Docker daemon changed; retaining session lock and private scratch")

    def _record_pending(self, phase: str) -> None:
        evidence.replace_record(
            self._marker,
            {
                "endpoint": self._cli_env["DOCKER_HOST"],
                "daemon_id": self._daemon,
                "label": self._owner,
                "name": self.container_name,
                "container_id": self._container_id or None,
                "phase": phase,
            },
        )

    def _container_env(self) -> dict[str, str]:
        env = server_proc.child_env(
            self.data_dir,
            8500,
            "127.0.0.1",
            feature_flags=self.feature_flags,
            domain=self.domain,
        )
        # Inside the container, paths map to /app/data (mounted from isolated scratch).
        for drop in (*env_gate.isolated_env(), "DATA_DIR", "TG_RUNTIME_DIR", "HOME", "USERPROFILE"):
            env.pop(drop, None)
        env["HOST"] = "0.0.0.0"
        env["PORT"] = "8500"
        env["PIKPAK_DIR"] = "/app/data/.pikpak"
        env["PIKPAK_META_DIR"] = "/app/data/upload_meta"
        self.headers = server_proc._secure_arm(env)
        return env

    def start(self) -> None:
        if not (env_gate.is_enabled() and os.environ.get(f"E2E_{self.domain.upper()}_APPROVED") == "1"):
            raise RuntimeError("Missing domain-specific approval")
        if self._cleanup_pending or self._marker.exists():
            raise RuntimeError("Previous Docker cleanup is unconfirmed")
        scratch_env.check_empty(self.data_dir)
        self._cli_env = _local_docker_env()
        env = self._container_env()
        with closing(sqlite3.connect(self.data_dir / "tg_service.db")) as db, db:
            db.execute(
                "UPDATE system_settings SET value=?,updated_at=? WHERE key='default_target_channel'",
                (env["DEFAULT_TARGET_CHANNEL"], int(time.time())),
            )
        _prepare_mount(self.data_dir, self._cli_env)
        self.child_env_snapshot = {
            "DATA_DIR": str(self.data_dir),
            "MAX_FILE_SIZE_MB": env["MAX_FILE_SIZE_MB"],
            "PREMIUM_MAX_FILE_SIZE_MB": env["PREMIUM_MAX_FILE_SIZE_MB"],
        }
        host = f"[{self.host}]" if ":" in self.host else self.host
        cmd = [
            "docker",
            "create",
            "--pull=never",
            "--name",
            self.container_name,
            "--label",
            self._owner,
            "--security-opt",
            "no-new-privileges:true",
            "-p",
            f"{host}:{self.port}:8500",
            "--mount",
            f"type=bind,src={self.data_dir},dst=/app/data",
        ]
        # Pass values through the private subprocess environment, never CLI arguments or exceptions.
        for key in sorted(env):
            cmd.extend(["-e", key])
        cmd.append(self.image_digest)
        self._daemon = _daemon_id(self._cli_env)
        self._record_pending("creating")
        self._cleanup_pending = True
        try:
            created = subprocess.run(
                cmd, env={**self._cli_env, **env}, check=True, capture_output=True, text=True, timeout=60
            )
            candidate = created.stdout.strip()
            if not re.fullmatch(r"[0-9a-f]{64}", candidate):
                raise RuntimeError("Missing Docker container ID")
            self._container_id = candidate
            self._record_pending("created")
            self._check_daemon()
            # Separate creation and start so even a lost launch response has a known owner and ID.
            subprocess.run(
                ["docker", "start", candidate], env=self._cli_env, check=True, capture_output=True, timeout=60
            )
            self._running = True
            self._record_pending("running")
        except BaseException:
            self.stop()
            raise

    def read_rows(self, db_path: Path, sql: str, params: tuple = ()) -> list[tuple]:
        """Use the running image's own UID and live WAL for admission and submission checks."""
        if not self._running or db_path.resolve() != self.data_dir / "tg_service.db":
            raise RuntimeError("Expected the active Docker scratch database")
        if not sql.startswith("SELECT "):
            raise ValueError("Only SELECT is supported for Docker service checks")
        self._check_daemon()
        res = subprocess.run(
            ["docker", "exec", "-i", self._container_id, "python", "-I", "-B", "-c", _READ_SERVICE_DB],
            input=json.dumps([sql, params]).encode("ascii"),
            env=self._cli_env,
            capture_output=True,
            timeout=30,
            check=True,
        )
        rows = json.loads(res.stdout)
        if not isinstance(rows, list) or not all(isinstance(row, list) for row in rows):
            raise RuntimeError("Invalid Docker query result")
        return [tuple(row) for row in rows]

    def sample_rss(self) -> int | None:
        if not self._running:
            return None
        try:
            rss = sample_container_rss_bytes(self._container_id, cli_env=self._cli_env)
        except (OSError, subprocess.SubprocessError):
            return None
        if rss is not None and rss > self.peak_rss_bytes:
            self.peak_rss_bytes = rss
        return rss

    def wait_ready(self, timeout: float = 300.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if server_proc._probe_ready(
                self.base_url,
                headers=self.headers,
                timeout=min(5.0, max(0.1, deadline - time.monotonic())),
            ):
                self.sample_rss()
                scratch_env.verified_account(self.data_dir / "tg_service.db", read_rows=self.read_rows)
                return
            time.sleep(1.0)
        self.refresh_logs()
        raise RuntimeError(f"Candidate container not ready within {timeout}s")

    def refresh_logs(self) -> None:
        """Replace the entire snapshot so repeated polls never double-count a transfer."""
        if not self._running:
            return
        res = subprocess.run(
            ["docker", "logs", self._container_id],
            env=self._cli_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=30,
            check=True,
        )
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        with os.fdopen(os.open(self.log_path, flags, 0o600), "wb") as log:
            log.write(res.stdout or b"")

    def _owned_container(self) -> str:
        # A container name alone is not proof that this invocation owns it.
        result = subprocess.run(
            ["docker", "ps", "--all", "--quiet", "--no-trunc", "--filter", f"label={self._owner}"],
            env=self._cli_env,
            capture_output=True,
            text=True,
            check=True,
            timeout=15,
        )
        candidate = result.stdout.strip()
        if candidate and not re.fullmatch(r"[0-9a-f]{64}", candidate):
            raise RuntimeError("Ambiguous candidate container ownership; retaining session lock")
        return candidate

    def _remove(self, container_id: str) -> None:
        self._check_daemon()
        if container_id:
            # The daemon may already have finished even if the client timed out.
            # Always query it again below before releasing the lease.
            with suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    ["docker", "rm", "-f", container_id],
                    env=self._cli_env,
                    capture_output=True,
                    timeout=30,
                    check=True,
                )
        if self._owned_container():
            raise RuntimeError("Docker removal unconfirmed; retaining session lock and private scratch")
        self._check_daemon()
        self._marker.unlink(missing_ok=True)
        self._running = self._cleanup_pending = False
        self._container_id = ""

    def stop(self) -> None:
        if not self._cleanup_pending:
            return
        self._check_daemon()
        if not self._container_id:
            self._container_id = self._owned_container()
        container_id = self._container_id
        # A lost response (even a nonzero CLI exit) can precede completion at the daemon.
        if not container_id:
            raise RuntimeError("Docker creation unconfirmed; retaining session lock and private scratch")
        try:
            self._record_pending("removing")
            if self._running:
                self.sample_rss()
                subprocess.run(
                    ["docker", "stop", "-t", "30", container_id],
                    env=self._cli_env,
                    capture_output=True,
                    timeout=45,
                    check=True,
                )
                self.refresh_logs()
        finally:
            # A subsequent cleanup attempt should retry only removal and confirmation.
            self._running = False
            self._remove(container_id)
