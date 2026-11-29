# GitHub Copilot Repository Instructions

Follow these concise project rules when proposing edits, generating code, or reviewing changes in `tg-media-hub`.

## Tech Stack & Architecture

- **Backend**: Python 3.12+, FastAPI, Telethon / FastTelethon, Pydantic v2, SQLite (WAL mode, baseline-only schema in `app/db/database.py`), managed exclusively with `uv` (`pyproject.toml` + `uv.lock`).
- **Frontend**: Vue 3.5+, TypeScript, Pinia, Naive UI, Vite 6 (`frontend/`), managed with Node.js 24+ and `pnpm 11.22.0` (`frontend/pnpm-lock.yaml`). Vite builds into `static/` (`emptyOutDir: true`); keep backend-owned static assets in `app/assets/`.
- **Strict Monotonic Layering**: Dependencies must flow downward only: `app/api/` -> `app/services/` -> `app/core/` -> `app/db/`. Never import upward, never import `app/db.*` directly from `app/api/`, and keep SQLite primitives encapsulated in `app/db/*_repository.py`.
- **Coding Conventions**:
  - Python: 4-space indentation, `snake_case`, 120-char line length (Ruff), typed FastAPI `response_model` contracts, no bare `except ...: pass` or `...` in `app/` or `run.py`.
  - Vue / TypeScript: 2-space indentation, `PascalCase` components, `camelCase` functions (oxfmt + oxlint + `vue-tsc`).
  - Use exact binary upload-limit wording (`2000 MiB (1.95 GiB)` standard / `4000 MiB (3.91 GiB)` Premium) and `upload_in_flight_per_connection` naming.
  - Keep `app/config.py` environment variables in sync with `.env.example`, and never put `file.py:line` references in documentation.
  - Follow Conventional Commits (e.g., `feat(api): ...`, `fix(frontend): ...`, `chore(ci): ...`).

## OpenAPI & `openapi-ts` Sync Requirement

`tests/api/openapi_snapshot.json` is the single source of truth for the REST API contract and is enforced in CI. Whenever any FastAPI route, request parameter, or response schema changes:

1. Update the OpenAPI snapshot:
   ```bash
   UPDATE_OPENAPI_SNAPSHOT=1 uv run pytest tests/api/test_openapi_snapshot.py
   ```
   (PowerShell: `$env:UPDATE_OPENAPI_SNAPSHOT="1"; uv run pytest tests/api/test_openapi_snapshot.py`)
2. Regenerate the frontend TypeScript SDK:
   ```bash
   cd frontend && pnpm run openapi-ts
   ```
3. Commit both `tests/api/openapi_snapshot.json` and `frontend/src/api/gen/`. **Never manually edit files under `frontend/src/api/gen/`.**

## Verification Commands

Run the relevant checks before opening or updating a PR.

### Backend (from repository root)
```bash
uv run ruff format --check .
uv run python scripts/lint_ratchet.py
uv run python scripts/lint_standards.py
uv run python scripts/lint_bare_except.py
uv run python scripts/verify_docs_consistency.py
uv run mypy
uv run bandit -r app/ -ll
TG_API_ID=1 TG_API_HASH=dummy TG_BOT_TOKENS="1:dummy" API_KEY=testkey \
  uv run pytest -q -n auto -m "not benchmark" --cov=app
```
- CI coverage gates require `>= 80%` across `app/` and `>= 87%` for `app/core/pipeline/`.
- Run opt-in Playwright (`tests/e2e_ui/`) and live Telegram (`tests/e2e_live/`) suites serially (without `-n auto`).

### Frontend (from `frontend/`)
```bash
pnpm run openapi-ts
pnpm run format:check
pnpm run lint
pnpm run typecheck
pnpm run test
pnpm run build
pnpm audit --audit-level=high
```

## Sensitive Files & Security Red Lines

- **Never commit, log, or hardcode credentials or runtime artifacts**: `.env`, `.env.*` (except `.env.example`), `*.session`, `*.session-*`, `.telegram-handover/`, `.pikpak/`, `*.pem`, `*.key`, `*.crt`, `*.har`, `trace.zip`, `data/`, `downloads/`, `*.db*`, `*.sqlite*`, `static/`.
- **Test sandbox isolation**: Tests must never create `*.session` or `*.db` files in the repository root (`tests/conftest.py` redirects all runtime state into `tests/.tmp/`).
- **Auth & SQL safety**: Never accept plaintext API keys or JWTs in URL query strings (use `X-API-Key` + `X-2FA-Token` headers, or short-TTL `?ticket=` from `POST /api/auth/media-ticket`). Always use parameterized SQL queries; never interpolate untrusted input into SQL.
- **Supply chain**: Pin GitHub Actions to full 40-char commit SHAs in `.github/workflows/*.yml`.
