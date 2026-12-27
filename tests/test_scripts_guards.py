"""Unit tests for repository guard, lint, and benchmark scripts."""

import importlib.util
import json
import os
import runpy
import shutil
import subprocess
import sys
import types
from pathlib import Path
from unittest.mock import patch

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_script(rel_path: str, module_name: str):
    path = REPO_ROOT / rel_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_lint_ratchet_empty_stdout_with_exit_one_raises():
    mod = _load_script("scripts/lint_ratchet.py", "lint_ratchet_mod")
    fake_proc = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="invalid ruff option")
    with patch.object(mod.subprocess, "run", return_value=fake_proc), pytest.raises(RuntimeError, match="无 JSON 输出"):
        mod.count_by_rule("app")


def test_lint_ratchet_corrupted_baseline_returns_two(tmp_path):
    mod = _load_script("scripts/lint_ratchet.py", "lint_ratchet_mod_bad_json")
    bad_baseline = tmp_path / "baseline.json"
    bad_baseline.write_text("{corrupt", encoding="utf-8")
    with (
        patch.object(mod, "BASELINE_PATH", bad_baseline),
        patch.object(mod, "count_by_rule", return_value={}),
        patch.object(sys, "argv", ["lint_ratchet.py"]),
    ):
        assert mod.main() == 2


def test_pyright_report_summary_rejects_zero_files_and_bad_root(tmp_path):
    mod = _load_script("scripts/pyright_report_summary.py", "pyright_summary_mod")

    zero_files = tmp_path / "zero.json"
    zero_files.write_text(
        json.dumps({"summary": {"errorCount": 0, "filesAnalyzed": 0}, "generalDiagnostics": []}),
        encoding="utf-8",
    )
    assert mod.main(["pyright_report_summary.py", str(zero_files)]) == 1

    bad_root = tmp_path / "list.json"
    bad_root.write_text("[]", encoding="utf-8")
    assert mod.main(["pyright_report_summary.py", str(bad_root)]) == 1

    valid = tmp_path / "valid.json"
    valid.write_text(
        json.dumps({"summary": {"errorCount": 0, "filesAnalyzed": 5}, "generalDiagnostics": []}),
        encoding="utf-8",
    )
    assert mod.main(["pyright_report_summary.py", str(valid)]) == 0


def test_lint_bare_except_records_syntax_errors_and_exits_two(tmp_path):
    mod = _load_script("scripts/lint_bare_except.py", "lint_bare_except_mod")
    bad_py = tmp_path / "broken.py"
    bad_py.write_text("def broken(:\n    pass\n", encoding="utf-8")
    parse_errors: list = []
    violations = mod.scan_file(str(bad_py), parse_errors=parse_errors)
    assert violations == []
    assert len(parse_errors) == 1

    good_py = tmp_path / "ok_early_return.py"
    good_py.write_text("def f():\n    try:\n        return 1\n    except ValueError:\n        return None\n")
    ok_errors: list = []
    assert mod.scan_file(str(good_py), parse_errors=ok_errors) == []
    assert ok_errors == []


def test_verify_docs_consistency_prefix_and_markdown_links(tmp_path):
    mod = _load_script("scripts/verify_docs_consistency.py", "verify_docs_mod")
    docs_dir = tmp_path / "docs"
    docs_dir.mkdir()
    (docs_dir / "bad.md").write_text("See /api/ta for tasks.\n", encoding="utf-8")

    fake_app = types.SimpleNamespace(openapi=lambda: {"paths": {"/api/tasks": {}, "/api/tasks/{task_id}": {}}})
    fake_main = types.SimpleNamespace(app=fake_app)
    with patch.dict(sys.modules, {"app.main": fake_main}):
        errs = mod.check_api_endpoints(str(docs_dir))
    assert any("/api/ta" in e for e in errs)

    (docs_dir / "bad.md").write_text(
        '```markdown\n[ignored](missing_in_code.md)\n```\n[Title](ok.md "hint")\n[Root](/docs/ok.md)\n',
        encoding="utf-8",
    )
    (docs_dir / "ok.md").write_text("# OK\n", encoding="utf-8")
    with patch.object(mod, "PROJECT_ROOT", str(tmp_path)):
        link_errs = mod.check_markdown_links(str(docs_dir))
    assert link_errs == []


def test_lint_bare_except_directory_walk_failure(tmp_path, monkeypatch, capfd):
    mod = _load_script("scripts/lint_bare_except.py", "walk_failure")
    blocked = tmp_path / "blocked"
    blocked.mkdir()
    scandir = mod.os.scandir

    def deny_blocked(path):
        if Path(path) == blocked:
            raise PermissionError(13, "controlled traversal failure", str(blocked))
        return scandir(path)

    # POSIX rmtree passes a directory fd to os.scandir during fixture teardown.
    with monkeypatch.context() as scoped:
        scoped.setattr(mod, "TARGET_PATHS", [str(tmp_path)])
        scoped.setattr(mod.os, "scandir", deny_blocked)
        with pytest.raises(SystemExit) as error:
            mod.main([])
    assert os.scandir is scandir
    assert error.value.code == 2
    stderr = capfd.readouterr().err
    assert str(blocked) in stderr
    assert "controlled traversal failure" in stderr


@pytest.fixture
def config_reference(tmp_path):
    for name in (
        "docs/guides/CONFIGURATION.md",
        "app/config.py",
        "tests/e2e_live/harness/env_gate.py",
        "tests/e2e_live/.env.example",
        ".env.example",
        "Dockerfile",
    ):
        dest = tmp_path / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO_ROOT / name, dest)
    return tmp_path / "docs/guides/CONFIGURATION.md"


@pytest.mark.parametrize(
    ("key", "replacement", "message"),
    [
        ("UPLOAD_PARALLEL_CONNECTIONS", "", "缺少配置行"),
        ("PIKPAK_PREFETCH_CONCURRENCY", "| `PIKPAK_PREFETCH_CONCURRENCY` | `3` |", "格式异常"),
        (
            "TASK_LOGS_RETENTION_PER_TASK",
            "| `TASK_LOGS_RETENTION_PER_TASK` | `int` | 否 | 5000 | file | text |",
            "应为",
        ),
        ("HOST", "| `HOST` | `str` | 否 | `localhost` | file | text |", "应为"),
    ],
)
def test_verify_docs_exits_one_for_bad_default_row(config_reference, tmp_path, key, replacement, message, capfd):
    mod = _load_script("scripts/verify_docs_consistency.py", "bad_defaults")
    rows = config_reference.read_text(encoding="utf-8").splitlines()
    index = next(i for i, row in enumerate(rows) if row.startswith(f"| `{key}` |"))
    rows[index] = replacement
    config_reference.write_text("\n".join(rows), encoding="utf-8")
    with patch.object(mod, "PROJECT_ROOT", str(tmp_path)), pytest.raises(SystemExit) as error:
        mod.main([])
    assert error.value.code == 1
    assert any(key in line and message in line for line in capfd.readouterr().out.splitlines())


def test_configuration_defaults_follow_code_despite_dotenv_and_process_env(config_reference, tmp_path, monkeypatch):
    from scripts.configuration_defaults import check_configuration_doc_parity

    monkeypatch.delenv("UPLOAD_PARALLEL_CONNECTIONS", raising=False)
    (tmp_path / ".env").write_text("UPLOAD_PARALLEL_CONNECTIONS=92\n", encoding="utf-8")
    monkeypatch.setenv("PIKPAK_PREFETCH_CONCURRENCY", "93")
    assert check_configuration_doc_parity(tmp_path) == []

    config = tmp_path / "app/config.py"
    original = 'os.getenv("UPLOAD_PARALLEL_CONNECTIONS", "2")'
    config.write_text(
        config.read_text(encoding="utf-8").replace(original, original.replace('"2"', '"7"')), encoding="utf-8"
    )
    errors = check_configuration_doc_parity(tmp_path)
    assert len(errors) == 1
    assert "UPLOAD_PARALLEL_CONNECTIONS" in errors[0] and "`7`" in errors[0]


@pytest.mark.parametrize("existing", [False, True])
def test_poster_missing_cjk_font_leaves_destination_untouched(tmp_path, existing, monkeypatch, capfd):
    mod = _load_script("scripts/generate_placeholder_poster.py", "poster_missing_font")
    output = tmp_path / "assets/poster.jpg"
    if existing:
        output.parent.mkdir()
        output.write_bytes(b"previous poster")
    with monkeypatch.context() as patcher:
        patcher.setattr(mod.os.path, "exists", lambda path: False)
        assert mod.main(["--output", str(output)]) == 1
    assert "CJK 字体" in capfd.readouterr().err
    if existing:
        assert output.read_bytes() == b"previous poster"
    else:
        assert not output.parent.exists()


def test_poster_rejects_loadable_font_without_required_glyphs(tmp_path, capfd):
    mod = _load_script("scripts/generate_placeholder_poster.py", "poster_missing_glyphs")
    output = tmp_path / "poster.jpg"
    # The replacement glyph and one required character both map to .notdef.
    font = types.SimpleNamespace(getmask=lambda char: b"missing" if char in ("\uffff", "媒") else b"glyph")
    with (
        patch.object(mod.os.path, "exists", return_value=True),
        patch.object(mod.ImageFont, "truetype", return_value=font),
    ):
        assert mod.main(["--output", str(output)]) == 1
    assert "CJK 字体" in capfd.readouterr().err
    assert not output.exists()


def test_bench_upload_speed_parse_setting_tuples():
    mod = _load_script("scripts/benchmarks/bench_upload_speed.py", "bench_upload_mod")
    assert mod._parse_setting_tuples(types.SimpleNamespace(settings=None, concurrency=None, in_flight=None)) == [
        (4, 1),
        (6, 1),
        (8, 1),
        (8, 2),
    ]
    assert mod._parse_setting_tuples(types.SimpleNamespace(settings=None, concurrency=8, in_flight=2)) == [(8, 2)]
    assert mod._parse_setting_tuples(types.SimpleNamespace(settings="3*2,5", concurrency=8, in_flight=2)) == [
        (3, 2),
        (5, 1),
    ]


def test_bench_true_multi_tcp_creates_missing_download_dir_and_file(tmp_path):
    mod = _load_script("scripts/benchmarks/bench_true_multi_tcp.py", "bench_multi_tcp_mod")
    target_dir = tmp_path / "nested_downloads"
    with patch.object(mod.settings, "DOWNLOAD_DIR", str(target_dir)):
        fh = mod._open_benchmark_output_sync(16)
        try:
            assert (target_dir / "test_multi_tcp.mp4").exists()
        finally:
            fh.close()
    assert (target_dir / "test_multi_tcp.mp4").stat().st_size == 16


def test_e2e_compare_exits_two_on_manifest_io_error(tmp_path):
    mod = _load_script("scripts/e2e_compare.py", "e2e_compare_mod")
    missing_manifest = tmp_path / "missing_manifest.json"
    with (
        patch.object(sys, "argv", ["e2e_compare.py", "--manifest", str(missing_manifest)]),
        patch.object(mod, "run_compare", side_effect=OSError("cannot read")),
        pytest.raises(SystemExit) as exc_info,
    ):
        mod.main()
    assert exc_info.value.code == 2


@pytest.mark.parametrize(
    "manifest",
    [
        [],
        {},
        {"parts": {}},
        {"parts": ["p1"]},
        {"parts": [], "source": []},
        {"parts": [], "tg_mirror": [None]},
        {"parts": [], "compare": None},
        {"parts": [{"plan": []}]},
        {"parts": [{"sent_attributes": []}]},
        {"parts": [{"sent_attributes": {"duration": "40"}}]},
        {"parts": [{"sent_attributes": {"duration": True}}]},
        {"parts": [{"sent_attributes": {"w": "1920"}}]},
        {"parts": [{"sent_attributes": {"h": True}}]},
        {"parts": [{"sent_attributes": {"h": 10.5}}]},
        {"parts": [{"sent_attributes": {"supports_streaming": "true"}}]},
        {"parts": [{"sent_attributes": {"supports_streaming": 1}}]},
        {"parts": [{"sent_attributes": {"supports_streaming": None}}]},
        {"parts": [{"header_len": "12"}]},
        {"parts": [{"path": 12}]},
        {"parts": [], "rolled_back": "false"},
    ],
)
def test_e2e_compare_exits_two_on_invalid_manifest_shape(tmp_path, manifest):
    mod = _load_script("scripts/e2e_compare.py", "e2e_compare_shape")
    path = tmp_path / "manifest.json"
    original = json.dumps(manifest)
    path.write_text(original, encoding="utf-8")
    with patch.object(sys, "argv", ["e2e_compare.py", "--manifest", str(path)]), pytest.raises(SystemExit) as exc_info:
        mod.main()
    assert exc_info.value.code == 2
    assert path.read_text(encoding="utf-8") == original
    assert list(tmp_path.iterdir()) == [path]


def test_e2e_compare_validation_error_omits_rejected_values(tmp_path, capsys):
    mod = _load_script("scripts/e2e_compare.py", "e2e_compare_redact")
    path = tmp_path / "manifest.json"
    sentinel = "SENSITIVE_BAD_VALUE_TOKEN"
    path.write_text(json.dumps({"parts": [{"sent_attributes": {"duration": sentinel}}]}), encoding="utf-8")
    with patch.object(sys, "argv", ["e2e_compare.py", "--manifest", str(path)]), pytest.raises(SystemExit) as exc_info:
        mod.main()
    assert exc_info.value.code == 2
    output = capsys.readouterr().out
    assert "parts.0.sent_attributes.duration" in output
    assert "float_type" in output
    assert sentinel not in output


def test_e2e_compare_accepts_subsecond_float_sent_duration(tmp_path):
    mod = _load_script("scripts/e2e_compare.py", "e2e_compare_subsec")
    path = tmp_path / "manifest.json"
    manifest = {
        "rolled_back": True,
        "parts": [
            {
                "part_name": "p1.mp4",
                "status": "sent",
                "channel": "fmp4",
                "plan": {"duration_sec": 0.5, "end_sec": 0.5},
                "sent_attributes": {
                    "duration": 0.5,
                    "w": 1920,
                    "h": 1080,
                    "supports_streaming": True,
                    "actual_dur": 0.5,
                },
            }
        ],
    }
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with patch.object(sys, "argv", ["e2e_compare.py", "--manifest", str(path)]), pytest.raises(SystemExit) as exc_info:
        mod.main()
    assert exc_info.value.code == 0


def test_e2e_compare_task_continues_after_invalid_manifest(tmp_path):
    mod = _load_script("scripts/e2e_compare.py", "e2e_compare_mixed_task")
    root = tmp_path / "task1"
    invalid = root / "a" / "manifest.json"
    valid = root / "b" / "manifest.json"
    invalid.parent.mkdir(parents=True)
    valid.parent.mkdir()
    invalid.write_text("null", encoding="utf-8")
    valid.write_text(json.dumps({"parts": [], "item_id": "keep-me"}), encoding="utf-8")
    with (
        patch.dict(os.environ, E2E_CAPTURE_DIR=str(tmp_path)),
        patch.object(sys, "argv", ["e2e_compare.py", "--task", root.name]),
        pytest.raises(SystemExit) as exc_info,
    ):
        mod.main()
    assert exc_info.value.code == 2
    compared = json.loads(valid.read_text(encoding="utf-8"))
    assert compared["item_id"] == "keep-me"
    assert compared["compare"]["status"] == "done"


@pytest.mark.parametrize("error", [PermissionError("access denied"), FileNotFoundError("directory removed")])
def test_e2e_compare_exits_two_on_task_scan_error(tmp_path, capsys, error):
    mod = _load_script("scripts/e2e_compare.py", "e2e_compare_task")
    root = tmp_path / "task1"
    root.mkdir()
    with (
        patch.dict(os.environ, E2E_CAPTURE_DIR=str(tmp_path)),
        patch.object(mod.os, "listdir", side_effect=error),
        patch.object(sys, "argv", ["e2e_compare.py", "--task", root.name]),
        pytest.raises(SystemExit) as exc_info,
    ):
        mod.main()
    assert exc_info.value.code == 2
    output = capsys.readouterr().out
    assert str(root) in output
    assert str(error) in output


@pytest.mark.parametrize("counts", [None, [], {"E": -1}, {"E": True}, {"E": 1.5}, {"E": "1"}])
@pytest.mark.parametrize("update", [False, True])
def test_lint_ratchet_rejects_invalid_nested_baseline_without_overwrite(tmp_path, counts, update):
    mod = _load_script("scripts/lint_ratchet.py", "invalid_nested_baseline")
    baseline = tmp_path / "baseline.json"
    original = json.dumps({"app": counts, "tests": {}})
    baseline.write_text(original)
    with (
        patch.object(mod, "BASELINE_PATH", baseline),
        patch.object(mod, "count_by_rule", return_value={}),
        patch.object(sys, "argv", ["lint_ratchet.py", *(["--update"] if update else [])]),
    ):
        assert mod.main() == 2
    assert baseline.read_text() == original


@pytest.mark.parametrize(
    ("content", "missing"),
    [
        ("```example```\n[Missing](missing.md)\n", True),
        ("```\n``` ```\n[Example](missing.md)\n```\n", False),
        ("~~~~ lang\n~~~\n[Example](missing.md)\n~~~~  \n[Missing](missing.md)", True),
        ("~~~ info`ok\n[Example](missing.md)\n~~~\n", False),
        ("    ```\n\n[Missing](missing.md)\n", True),
        ("\t```\n\n[Missing](missing.md)\n", True),
        ("   ```\n[Example](missing.md)\n   ```\n[Missing](missing.md)\n", True),
        ("```\n    ```\n[Example](missing.md)\n```\n", False),
        ("~~~\n    ~~~\n[Example](missing.md)\n~~~\n", False),
        ("- item\n  - nested\n\n    ```\n    [Example](missing.md)\n    ```\n[Missing](missing.md)\n", True),
        ("- item\n  - nested\n\n    ```\n    [Example](missing.md)\n    ```\n", False),
        ("- item\n  - nested\n\n    ```\n        ```\n    [Example](missing.md)\n    ```\n", False),
        ("- item\n  - nested\n\n        ```\n\n[Missing](missing.md)\n", True),
        ("- item\n\n    ```\n    [Example](missing.md)\n    ```\n", False),
        ("- ```\n  [Example](missing.md)\n  ```\n[Missing](missing.md)\n", True),
        ("- ```\n  example\n\n[Missing](missing.md)\n", True),
        ("- ~~~\n  [Example](ignored.md)\n\n[Missing](missing.md)\n", True),
        ("- ```\n  example\n- [Missing](missing.md)\n", True),
        ("- item\n  - ```\n    example\n\n  [Missing](missing.md)\n", True),
        ("- item\n\n    ```\n  [Example](missing.md)\n\n  more code\n", False),
        ("```\n- item\n\n[Example](missing.md)\n", False),
    ],
)
def test_markdown_fence_boundaries(tmp_path, content, missing):
    mod = _load_script("scripts/verify_docs_consistency.py", "fence_boundaries")
    (tmp_path / "doc.md").write_text(content)
    assert bool(mod.check_markdown_links(str(tmp_path))) is missing


@pytest.mark.parametrize(
    ("url", "override", "accepted"),
    [
        ("http://localhost:8500@attacker.example", "0", False),
        ("http://localhost:8500@attacker.example", "1", False),
        ("https://user@example.com", "0", False),
        ("http://localhost.evil", "0", False),
        ("http://example.com", "0", False),
        ("http://example.com", "1", True),
        ("http://localhost:8500", "0", True),
        ("http://127.0.0.1:8500", "0", True),
        ("http://[::1]:8500", "0", True),
        ("https://example.com", "0", True),
    ],
)
def test_accept_2fa_url_guard(url, override, accepted):
    import os

    wsl_vars = "BASE_URL/u:ALLOW_INSECURE_HTTP/u:API_KEY/u"
    wslenv = ":".join(filter(None, [os.environ.get("WSLENV"), wsl_vars]))
    # No key: accepted URLs stop at the key guard, before any network request.
    result = subprocess.run(
        ["bash", "scripts/accept_2fa.sh"],
        cwd=REPO_ROOT,
        env={**os.environ, "BASE_URL": url, "ALLOW_INSECURE_HTTP": override, "API_KEY": "", "WSLENV": wslenv},
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1
    assert ("API_KEY" in result.stdout) is accepted


def test_bench_redirect_is_caught_by_health_check():
    import urllib.error
    import urllib.request

    mod = _load_script("scripts/benchmarks/bench_runner.py", "bench_redirect")
    req = urllib.request.Request("http://127.0.0.1/api/tasks")
    with pytest.raises(urllib.error.HTTPError):
        mod._NoRedirectHandler().redirect_request(req, None, 302, "Found", {}, "http://example.com")
    with (
        patch.object(mod, "_safe_request", return_value=req),
        patch.object(mod._OPENER, "open", side_effect=urllib.error.HTTPError(req.full_url, 302, "", {}, None)),
    ):
        assert mod.check_server_health() is False


def test_bench_https_pins_connection_and_preserves_tls_hostname():
    from unittest.mock import MagicMock

    mod = _load_script("scripts/benchmarks/bench_runner.py", "bench_pinned_https")
    with (
        patch.object(mod, "SERVER_URL", "https://internal.example:8443"),
        patch.object(mod.socket, "gethostbyname", return_value="127.0.0.1") as resolve,
    ):
        req = mod._safe_request("/api/tasks")
    resolve.assert_called_once_with("internal.example")
    context = MagicMock()
    handler = mod._PinnedHTTPSHandler(context=context)
    sock = MagicMock()
    with patch.object(mod.socket, "create_connection", return_value=sock) as connect:

        def open_connection(factory, request, **kwargs):
            conn = factory(request.host, context=kwargs["context"])
            conn.connect()

        with patch.object(handler, "do_open", side_effect=open_connection):
            handler.https_open(req)
    assert connect.call_args.args[0] == ("127.0.0.1", 8443)
    context.wrap_socket.assert_called_once_with(sock, server_hostname="internal.example")


@pytest.mark.parametrize("value", [False, -1, 0.9, "0", None])
def test_pyright_rejects_malformed_error_count(tmp_path, value):
    mod = _load_script("scripts/pyright_report_summary.py", "pyright_invalid_count")
    path = tmp_path / "report.json"
    path.write_text(json.dumps({"summary": {"filesAnalyzed": 1, "errorCount": value}}))
    assert mod.main(["pyright_report_summary.py", str(path)]) == 1


@pytest.mark.parametrize(
    ("relative_path", "fixture"),
    [
        ("tests/core/test_acceptance_offline.py", "012345" + "6789ab"),
        ("tests/core/test_telegram_recovery_offline.py", "012345" + "6789ab"),
        ("tests/core/test_private_staging_offline.py", "a1b2c3" + "d4e5f6"),
        ("tests/e2e_live/harness/private_staging.py", "fail_child_keys=" + "fail_child_keys"),
        ("tests/core/test_acceptance_offline.py", "abcd12" + "345678"),
        ("tests/db/test_foreign_keys_closure.py", "abcdef0123456789" + "abcdef"),
        ("tests/api/test_media_ticket.py", "synth_ticket_" + "secret_9876543210"),
    ],
)
def test_gitleaks_fixture_allowlist_requires_exact_secret_and_file(tmp_path, relative_path, fixture):
    import secrets
    import shutil

    cli = shutil.which("gitleaks")
    if cli is None:
        pytest.skip("requires Gitleaks CLI")
    path = tmp_path / relative_path
    path.parent.mkdir(parents=True)

    def scan(value):
        path.write_text(f'api_key = "{value}"', encoding="utf-8")
        return subprocess.run(
            [cli, "dir", "--redact", "--config", str(REPO_ROOT / ".gitleaks.toml"), "."],
            cwd=tmp_path,
            capture_output=True,
        ).returncode

    assert scan(fixture) == 0
    assert scan(fixture + secrets.token_hex(16)) == 1
    path.unlink()
    path = tmp_path / "nested" / path.relative_to(tmp_path)
    path.parent.mkdir(parents=True)
    assert scan(fixture) == 1


def test_web_benchmark_uses_credentials_progress_and_incremental_logs(monkeypatch, capsys):
    from io import BytesIO

    mod = _load_script("scripts/benchmarks/bench_runner.py", "bench_api")
    monkeypatch.setenv("BENCH_API_KEY", "fixture-key")
    monkeypatch.setenv("BENCH_2FA_TOKEN", "fixture-session")
    monkeypatch.setattr(mod.time, "sleep", lambda _: None)
    requests = []
    responses = iter(
        [
            [],
            {"task_id": "abc"},
            {"status": "running", "progress": {"processed_bytes": 1, "total_bytes": 2, "speed_mb_s": 3}},
            {"logs": [{"time": "now", "message": "working"}], "last_seq": 5},
            {"status": "completed"},
            {"logs": [], "last_seq": 5},
        ]
    )

    def serve(request, timeout):
        headers = dict((k.lower(), v) for k, v in request.header_items())
        assert headers["x-api-key"] == "fixture-key" and headers["x-2fa-token"] == "fixture-session"
        requests.append(request.selector)
        response = BytesIO(json.dumps(next(responses)).encode())
        response.status = 200
        return response

    monkeypatch.setattr(mod._OPENER, "open", serve)
    mod.run_benchmark(server_url="http://127.0.0.1:8500")
    assert requests == [
        "/api/tasks",
        "/api/download/link",
        "/api/tasks/abc",
        "/api/tasks/abc/logs?after_seq=0",
        "/api/tasks/abc",
        "/api/tasks/abc/logs?after_seq=5",
    ]
    output = capsys.readouterr().out
    assert "50.0%" in output and "3.00 MB/s" in output and "working" in output


def test_gitleaks_workflow_detects_merge_only_secret(tmp_path, monkeypatch):
    import re
    import secrets
    import shutil

    gitleaks = shutil.which("gitleaks")
    if gitleaks is None:
        pytest.skip("Gitleaks CLI required for merge-history integration regression")

    # This disposable repository must not inherit signing, hooks or partial
    # GIT_CONFIG_KEY/VALUE pairs after Windows environment restoration.
    monkeypatch.setenv("GIT_CONFIG_COUNT", "0")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")

    def git(*args):
        return subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True, text=True).stdout.strip()

    git("init", "-b", "main")
    git("config", "user.email", "test@example.invalid")
    git("config", "user.name", "Regression Test")
    (tmp_path / "base").write_text("base")
    git("add", ".")
    git("commit", "-m", "base")
    base = git("rev-parse", "HEAD")
    git("checkout", "-b", "side")
    (tmp_path / "side").write_text("side")
    git("add", ".")
    git("commit", "-m", "side")
    git("checkout", "main")
    (tmp_path / "main").write_text("main")
    git("add", ".")
    git("commit", "-m", "main")
    git("merge", "--no-ff", "--no-commit", "side")
    # Synthetic, deliberately detectable token exists in neither parent.
    (tmp_path / "merge.env").write_text(f'api_key="{secrets.token_hex(32)}"\n')
    git("add", ".")
    git("commit", "-m", "merge-only fixture")
    head = git("rev-parse", "HEAD")

    def scan(options):
        return subprocess.run(
            [gitleaks, "git", "--redact", "--log-opts=" + options, "."],
            cwd=tmp_path,
            capture_output=True,
            text=True,
        ).returncode

    assert scan(f"{base}..{head}") == 0  # Demonstrate the original blind spot.
    workflow = (REPO_ROOT / ".github/workflows/security.yml").read_text()
    options = re.findall(r'--log-opts="([^"]+)"', workflow)
    assert len(options) == 3
    for template in options:
        option = template
        for variable, value in (
            ("PR_BASE_SHA", base),
            ("PUSH_BEFORE_SHA", base),
            ("PR_HEAD_SHA", head),
            ("HEAD_SHA", head),
        ):
            option = option.replace("${" + variable + "}", value)
        assert scan(option) == 1


@pytest.mark.parametrize(
    ("rel_path", "use_main_argv"),
    [
        ("scripts/pyright_report_summary.py", ["pyright_report_summary.py", "--help"]),
        ("scripts/lint_standards.py", ["--help"]),
        ("scripts/lint_bare_except.py", ["--help"]),
        ("scripts/verify_docs_consistency.py", ["--help"]),
        ("scripts/generate_placeholder_poster.py", ["--help"]),
        ("scripts/verify_transit.py", None),
        ("scripts/benchmarks/bench_download_speed.py", None),
        ("scripts/benchmarks/bench_multi_client_speed.py", None),
        ("scripts/benchmarks/bench_true_multi_tcp.py", None),
        ("scripts/benchmarks/bench_runner.py", None),
    ],
)
def test_scripts_support_help_without_side_effects(rel_path, use_main_argv, monkeypatch, capsys):
    def _invoke():
        if use_main_argv is not None:
            mod = _load_script(rel_path, f"help_smoke_{Path(rel_path).stem}")
            mod.main(use_main_argv)
            return
        monkeypatch.setattr(sys, "argv", [Path(rel_path).name, "--help"])
        runpy.run_path(str(REPO_ROOT / rel_path), run_name="__main__")

    with pytest.raises(SystemExit) as exc_info:
        _invoke()
    assert exc_info.value.code == 0
    captured = capsys.readouterr()
    assert "usage:" in captured.out


@pytest.mark.parametrize("layer", ["api", "services", "core"])
@pytest.mark.parametrize("primitive", ["get_db", "db_cursor", "db_immediate_tx"])
def test_lint_standards_rejects_db_primitives_outside_db_layer(tmp_path, monkeypatch, layer, primitive):
    mod = _load_script("scripts/lint_standards.py", f"lint_standards_prim_{layer}_{primitive}")
    target = tmp_path / "app" / layer / "sample.py"
    target.parent.mkdir(parents=True)
    target.write_text(f"from app.db.database import {primitive}\n", encoding="utf-8")
    monkeypatch.setattr(mod, "REPO_ROOT", tmp_path)

    errors = mod.check_layering_boundaries()
    assert any(f"app/{layer}" in err and primitive in err for err in errors)


def test_lint_standards_allows_core_repository_imports(tmp_path, monkeypatch):
    mod = _load_script("scripts/lint_standards.py", "lint_standards_core_repo_ok")
    target = tmp_path / "app" / "core" / "sample.py"
    target.parent.mkdir(parents=True)
    target.write_text("from app.db.task_repository import TaskQueueRepository\n", encoding="utf-8")
    monkeypatch.setattr(mod, "REPO_ROOT", tmp_path)

    assert mod.check_layering_boundaries() == []


@pytest.mark.parametrize(
    ("status", "accessible", "expected"),
    [
        ("unconfigured", False, "未检查"),
        ("partially_healthy", True, "群组可访问"),
        ("degraded", False, "无权访问或离线"),
    ],
)
async def test_transit_health_distinguishes_unconfigured_from_failed_probe(
    monkeypatch, capsys, status, accessible, expected
):
    from unittest.mock import AsyncMock

    mod = _load_script("scripts/verify_transit.py", "verify_transit_health_guard")
    monkeypatch.setattr(mod, "init_db", lambda: None)
    monkeypatch.setattr(
        mod, "client_manager", types.SimpleNamespace(initialize=AsyncMock(), disconnect_all=AsyncMock())
    )
    monkeypatch.setattr(
        mod.TransitBridgeService,
        "verify_transit_group_health",
        AsyncMock(return_value={"status": status, "userbot_accessible": accessible, "message": "诊断结果"}),
    )
    assert await mod.main() == 0
    output = capsys.readouterr().out
    assert expected in output
    assert "诊断结果" in output
    assert "配置完全健康" not in output
