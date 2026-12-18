"""Run with uv run --no-dev python scripts/check_production.py. Never import checkout settings."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

PROBE = r"""
import asyncio, importlib.util, sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
attempts = []
def offline(event, args):
    # ctypes.util.find_library reads the local loader cache while importing Telethon.
    if (sys.platform == "linux" and event == "subprocess.Popen"
            and args[0] == "/sbin/ldconfig" and args[1] == ["/sbin/ldconfig", "-p"]):
        return
    if event=="socket.connect" and args[1][0] in ("127.0.0.1","::1"):
        return
    if event in {"socket.connect","socket.getaddrinfo","subprocess.Popen"}:
        attempts.append(event)
        raise RuntimeError(event)
sys.addaudithook(offline)
for package in ("tests", "pytest", "playwright", "httpx","app.core.e2e_compare"):
    assert importlib.util.find_spec(package) is None, package
import run
from app.config import settings
from app.main import app,read_root
from app.core.e2e_capture import E2ECaptureSession

assert settings.API_ID == 1 and not settings.E2E_CAPTURE_MODE
assert settings.DEFAULT_TARGET_CHANNEL == "-1009000000011"
assert Path(settings.PLACEHOLDER_ASSET_PATH).is_file()
assert (Path(settings.STATIC_DIR)/"index.html").is_file()
assert run.parse_cli_args([]).port is None
paths = app.openapi()["paths"]
assert {"/api/tasks","/api/settings","/api/auth/status","/metrics","/"} <= paths.keys()
actual = set()
for route in app.routes:
    for item in route.effective_route_contexts() if hasattr(route,"effective_route_contexts") else [route]:
        actual.add((item.path or item.starlette_route.path).replace(":path}", "}"))
assert actual - paths.keys() == {"/static","/favicon.ico","/docs","/redoc","/openapi.json","/ws/progress"}, actual - paths.keys()
assert not paths.keys() - actual
assert not any(part in p.lower() for p in actual for part in ("e2e","inject","fault","test-control"))
async def boot():
    async with app.router.lifespan_context(app):
        assert "synthetic" in await read_root()
        assert Path(settings.DB_PATH).exists()
        assert not app.state.client_manager.is_default_account_admitted()
asyncio.run(boot())
assert not attempts, attempts
print("Clean restricted startup:",len(actual),"routes,",len(paths),"schema paths")
"""


def check_image(archive: Path):
    """Read an offline docker save archive. Check even files hidden by later whiteouts."""
    required = {
        "app/LICENSE",
        "app/run.py",
        "app/app/config.py",
        "app/app/core/e2e_capture.py",
        "app/app/assets/placeholder_poster.jpg",
        "app/static/index.html",
        "usr/local/bin/pikpak",
        "usr/local/bin/ffmpeg",
        "usr/local/bin/ffprobe",
    }
    missing = required.copy()
    with tarfile.open(archive) as outer:
        manifest = outer.extractfile("manifest.json")
        [image] = json.load(manifest)
        config = json.load(outer.extractfile(image["Config"]))["config"]
        if config["User"] != "65532:65532" or config["Cmd"] != ["python", "run.py"]:
            raise ValueError("Unexpected runtime user or command")
        for layer in image["Layers"]:
            with tarfile.open(fileobj=outer.extractfile(layer), mode="r|*") as files:
                for entry in files:
                    name = entry.name.removeprefix("./")
                    if ".." in name.split("/") or name.startswith("/"):
                        raise ValueError("Invalid archive path")
                    if name.rstrip("/") == "app" and not entry.isdir():
                        raise ValueError("Non-regular application root")
                    if (name in required or name.startswith("app/")) and not entry.isfile():
                        if entry.isdir() and name not in required:
                            continue
                        raise ValueError(f"Non-regular runtime input: {name}")
                    if entry.isdir():
                        continue
                    if name.startswith("app/") and not _allowed(name):
                        raise ValueError(f"Unexpected application file in layer: {name}")
                    missing.discard(name)
    if missing:
        raise ValueError(f"Missing runtime files: {sorted(missing)}")


def _allowed(name):
    path = Path(name)
    if name in ("app/LICENSE", "app/run.py", "app/app/assets/placeholder_poster.jpg"):
        return True
    if any(p == "private" or p.startswith((".", "test", "e2e_compare")) for p in path.parts):
        return False
    if name.startswith("app/static/"):
        return path.suffix in {".js", ".css", ".html", ".svg", ".webmanifest", ".png", ".ico", ".woff", ".woff2"}
    return name.startswith(("app/app/", "app/__pycache__/")) and path.suffix in {".py", ".pyc"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--image-tar", type=Path)
    args = parser.parse_args()
    if args.image_tar:
        check_image(args.image_tar)

    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp)
        for source in [
            *ROOT.glob("app/**/*.py"),
            ROOT / "app/assets/placeholder_poster.jpg",
            ROOT / "run.py",
            ROOT / "LICENSE",
        ]:
            if source.name == "e2e_compare.py":
                continue
            dest = stage / source.relative_to(ROOT)
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, dest)
        (stage / "static").mkdir()
        (stage / "static/index.html").write_text("<html>synthetic</html>", encoding="utf-8")
        (stage / ".env").write_text(
            "TG_API_ID=1\nTG_API_HASH=dummy\nTG_BOT_TOKENS=1:dummy\nDEFAULT_TARGET_CHANNEL=-1009000000011\n",
            encoding="utf-8",
        )
        env = {k: v for k, v in os.environ.items() if k.upper() in {"SYSTEMROOT", "TEMP", "TMP", "PATH", "WINDIR"}}
        env.update(E2E_LIVE="1", E2E_INJECTION="drop", E2E_TG_API_ID="invalid", TEST_CHANNEL_LINK="foreign")
        subprocess.run([sys.executable, "-I", "-X", "utf8", "-c", PROBE], cwd=stage, env=env, check=True, timeout=60)


if __name__ == "__main__":
    main()
