"""Compare configuration reference rows with defaults from a clean checkout environment."""

import json
import os
import re
import runpy
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

# Public environment names that differ from their Settings attributes.
SETTING_NAMES = {
    "TG_API_ID": "API_ID",
    "TG_API_HASH": "API_HASH",
    "TG_BOT_TOKENS": "BOT_TOKENS",
    "TG_DEFAULT_PHONE": "DEFAULT_PHONE",
    "TG_BOOTSTRAP_TOKEN": "BOOTSTRAP_TOKEN",
    "TG_PORT": "PORT",
    "MAX_FILE_SIZE_MB": "MAX_FILE_SIZE_MIB",
    "PREMIUM_MAX_FILE_SIZE_MB": "PREMIUM_MAX_FILE_SIZE_MIB",
    "USERBOT_UPLOAD_THRESHOLD": "USERBOT_UPLOAD_THRESHOLD_MB",
}
DOCKER_KEYS = ("PIKPAK_DIR", "PIKPAK_NO_UPDATE_NOTIFIER", "PIKPAK_NO_LOG")


def _read_defaults(root: Path) -> dict[str, tuple[str, str]]:
    # config.py reads .env relative to __file__ and creates directories on import.
    # Run the actual definitions in a temporary tree in the isolated child process.
    with tempfile.TemporaryDirectory() as tmp:
        sandbox = Path(tmp)
        config = Path("app/config.py")
        harness = Path("tests/e2e_live/harness/env_gate.py")
        for source in (config, harness):
            (sandbox / source).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(root / source, sandbox / source)
        settings = runpy.run_path(str(sandbox / config))["settings"]
        gate = runpy.run_path(str(sandbox / harness))
        auxiliary = dict(gate["DEFAULTS"])
        auxiliary.update(
            E2E_LIVE_HOST=gate["server_host"](),
            E2E_LIVE_MAX_FILE_SIZE_MB=gate["max_file_size_mb"](),
            E2E_LIVE_PREMIUM_MAX_FILE_SIZE_MB=gate["premium_max_file_size_mb"](),
            E2E_CAPTURE_MODE=settings.E2E_CAPTURE_MODE,
            E2E_CAPTURE_DIR=settings.E2E_CAPTURE_DIR,
        )
        template = root / "tests/e2e_live/.env.example"
        test_values = gate["load_config"](template)
        test_keys = set(re.findall(r"^([A-Z][A-Z0-9_]+)=", template.read_text(encoding="utf-8"), re.MULTILINE))
        if test_keys != auxiliary.keys():
            raise ValueError(f"Test template mismatch: {test_keys ^ auxiliary.keys()}")

        dockerfile = (root / "Dockerfile").read_text(encoding="utf-8").replace("\\\n", " ")
        docker_env = {}
        for env in re.findall(r"^ENV (.+)$", dockerfile, re.MULTILINE):
            docker_env.update(token.split("=", 1) for token in shlex.split(env) if "=" in token)
        for key in DOCKER_KEYS:
            auxiliary[key] = docker_env[key] if key == "PIKPAK_DIR" else int(docker_env[key])

        example = (root / ".env.example").read_text(encoding="utf-8")
        keys = set(re.findall(r"^[ \t#]*([A-Z][A-Z0-9_]+)=", example, re.MULTILINE))
        keys.discard("TG_API_KEY")  # Removed alias, documented outside the defaults table.
        if keys & test_keys:
            raise ValueError(f"Test settings in production template: {keys & test_keys}")
        keys.update(test_keys)
        defaults = {}
        for key in sorted(keys):
            value = auxiliary[key] if key in auxiliary else getattr(settings, SETTING_NAMES.get(key, key))
            if isinstance(value, list):
                value = ",".join(value)
            if isinstance(value, str) and Path(value).is_relative_to(sandbox):
                value = Path(value).relative_to(sandbox).as_posix()
            kind = type(value).__name__ if value is not None else ("int" if key == "TG_API_ID" else "str")
            display = str(value).lower() if isinstance(value, bool) else str(value)
            expected = str(int(value)) if isinstance(value, bool) else display
            if key in test_keys and expected != test_values.get(key, ""):
                raise ValueError(f"Test default mismatch: {key}")
            defaults[key] = (kind, display if display else '""')
        return defaults


def check_configuration_doc_parity(root: Path) -> list[str]:
    doc = root / "docs/guides/CONFIGURATION.md"
    child = subprocess.run(
        [sys.executable, "-I", "-X", "utf8", __file__, str(root.resolve())],
        capture_output=True,
        encoding="utf-8",
    )
    if child.returncode:
        return [f"无法读取代码默认值: {child.stderr.strip()}"]
    defaults = json.loads(child.stdout)
    try:
        lines = doc.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        return [str(exc)]

    errors = []
    seen = set()
    required = {
        "TG_API_ID": "**是**",
        "TG_API_HASH": "**是**",
        "TG_BOT_TOKENS": "**是**",
        "API_KEY": "公网部署",
        "CONSOLE_REQUIRE_API_KEY": "公网反代",
        "PIKPAK_FMP4_STAGE_SENDER": "启用暂存时",
        "PIKPAK_FMP4_STAGE_CHANNEL": "启用暂存时",
    }
    for number, line in enumerate(lines, 1):
        row = line.strip()
        if not row.startswith("|") or row.startswith(("| 环境变量名", "| :---")):
            continue
        cells = [cell.strip() for cell in row[1:-1].split("|")]
        if not row.endswith("|") or len(cells) != 6 or not all(cells):
            errors.append(f"{doc}:{number}: 配置表行格式异常 ({cells[0]})")
            continue
        for name in re.split(r"\s*/\s*", cells[0]):
            key = name.strip("`")
            if name != f"`{key}`" or key not in defaults:
                errors.append(f"{doc}:{number}: 无法识别配置项 {name}")
                continue
            if key in seen:
                errors.append(f"{doc}:{number}: 重复配置行 {key}")
            seen.add(key)
            kind, value = defaults[key]
            expected = [f"`{kind}`", required.get(key, "否"), f"`{value}`"]
            if cells[1:4] != expected:
                errors.append(f"{doc}:{number}: {key} 配置行应为 {' | '.join(expected)}，实为 {' | '.join(cells[1:4])}")
    errors.extend(f"{doc}: 缺少配置行 {key}" for key in sorted(defaults.keys() - seen))
    return errors


if __name__ == "__main__":
    for key in list(os.environ):
        if key not in {"SYSTEMROOT", "TEMP", "TMP", "TMPDIR"}:
            del os.environ[key]
    print(json.dumps(_read_defaults(Path(sys.argv[1]))))
