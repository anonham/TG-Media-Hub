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
import subprocess
import sys
import time
from pathlib import Path

from . import env_gate, scratch_env, server_proc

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
    """Create or verify an isolated production-only venv from frozen ``uv.lock`` (no dev deps)."""
    root = repo_root or env_gate.REPO_ROOT
    py = venv_python_path(venv_dir)
    if not py.is_file():
        req_file = venv_dir.parent / f"{venv_dir.name}_requirements.txt"
        venv_dir.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["uv", "venv", str(venv_dir), "--python", "3.12"],
            cwd=str(root),
            check=True,
            capture_output=True,
            text=True,
            timeout=120,
        )
        subprocess.run(
            ["uv", "export", "--frozen", "--no-dev", "--no-hashes", "-o", str(req_file)],
            cwd=str(root),
            check=True,
            capture_output=True,
            text=True,
            timeout=120,
        )
        try:
            subprocess.run(
                ["uv", "pip", "install", "--python", str(py), "-r", str(req_file)],
                cwd=str(root),
                check=True,
                capture_output=True,
                text=True,
                timeout=300,
            )
        finally:
            req_file.unlink(missing_ok=True)
    version = verify_nodev_python(py)
    return py, version


def inspect_docker_image_digest(image_ref: str) -> str:
    """Read immutable image ID/digest from local Docker daemon (never pulls)."""
    res = subprocess.run(
        ["docker", "image", "inspect", image_ref, "--format", "{{json .Id}}"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"Docker image not found locally: {image_ref}")
    digest = json.loads(res.stdout.strip())
    if not isinstance(digest, str) or not digest.startswith("sha256:"):
        raise RuntimeError("Unexpected Docker image digest")
    return digest


def verify_docker_image_archive(image_ref: str, tar_dest: Path) -> str:
    """Export image via ``docker save`` and validate all layers using ``scripts/check_production.py``."""
    digest = inspect_docker_image_digest(image_ref)
    tar_dest.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["docker", "save", "-o", str(tar_dest), image_ref],
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )
    from scripts.check_production import check_image

    check_image(tar_dest)
    return digest


def sample_container_rss_bytes(container_name: str) -> int | None:
    """Single non-blocking ``docker stats --no-stream`` sample returning container RSS in bytes."""
    res = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", container_name],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    if res.returncode != 0:
        return None
    return parse_docker_mem_bytes(res.stdout.strip())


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
        self.image_ref = image_ref
        self.image_digest = image_digest
        self.data_dir = data_dir.resolve()
        self.port = port
        self.host = str(address)
        self.domain = domain
        self.feature_flags = dict(feature_flags)
        self.container_name = container_name or f"tg_hub_e2e_{os.getpid()}_{port}"
        self.headers: dict[str, str] = {}
        url_host = f"[{self.host}]" if address.version == 6 else self.host
        self.base_url = f"http://{url_host}:{port}"
        self.log_path = self.data_dir / "server_stdout.log"
        self.child_env_snapshot: dict[str, str] | None = None
        self.peak_rss_bytes: int = 0
        self._running = False

    def _container_env(self) -> dict[str, str]:
        env = server_proc.child_env(
            self.data_dir,
            8500,
            "127.0.0.1",
            feature_flags=self.feature_flags,
            domain=self.domain,
        )
        # Inside the container, paths map to /app/data (mounted from isolated scratch).
        for drop in (
            "DATA_DIR",
            "TG_RUNTIME_DIR",
            "HOME",
            "USERPROFILE",
            "TEMP",
            "TMP",
            "SYSTEMROOT",
            "WINDIR",
            "PATH",
        ):
            env.pop(drop, None)
        env["HOST"] = "0.0.0.0"
        env["PORT"] = "8500"
        env["PIKPAK_DIR"] = "/app/data/.pikpak"
        env["PIKPAK_META_DIR"] = "/app/data/upload_meta"
        self.headers = server_proc._secure_arm(env)
        return env

    def start(self) -> None:
        scratch_env.check_empty(self.data_dir)
        if not (env_gate.is_enabled() and os.environ.get(f"E2E_{self.domain.upper()}_APPROVED") == "1"):
            raise RuntimeError("Missing domain-specific approval")
        env = self._container_env()
        self.child_env_snapshot = {
            "DATA_DIR": str(self.data_dir),
            "MAX_FILE_SIZE_MB": env["MAX_FILE_SIZE_MB"],
            "PREMIUM_MAX_FILE_SIZE_MB": env["PREMIUM_MAX_FILE_SIZE_MB"],
        }
        cmd = [
            "docker",
            "run",
            "-d",
            "--name",
            self.container_name,
            "--security-opt",
            "no-new-privileges:true",
            "-p",
            f"{self.host}:{self.port}:8500",
            "-v",
            f"{self.data_dir}:/app/data",
        ]
        for key, value in sorted(env.items()):
            cmd.extend(["-e", f"{key}={value}"])
        cmd.append(self.image_ref)
        subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=60)
        self._running = True

    def sample_rss(self) -> int | None:
        if not self._running:
            return None
        rss = sample_container_rss_bytes(self.container_name)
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
                scratch_env.verified_account(self.data_dir / "tg_service.db")
                return
            time.sleep(1.0)
        self._dump_logs()
        raise RuntimeError(f"Candidate container not ready within {timeout}s")

    def _dump_logs(self) -> None:
        res = subprocess.run(
            ["docker", "logs", self.container_name],
            capture_output=True,
            timeout=30,
            check=False,
        )
        self.log_path.write_bytes((res.stdout or b"") + (res.stderr or b""))

    def stop(self) -> None:
        if not self._running:
            return
        self.sample_rss()
        subprocess.run(
            ["docker", "stop", "-t", "30", self.container_name], capture_output=True, timeout=45, check=False
        )
        self._dump_logs()
        subprocess.run(["docker", "rm", "-f", self.container_name], capture_output=True, timeout=30, check=False)
        self._running = False
