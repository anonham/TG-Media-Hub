# Repository Guidelines

## Project Structure

TG Media Hub pairs a FastAPI backend with a Vue 3 management console. Keep backend dependencies flowing from `app/api/` (HTTP routes) through `app/services/` (orchestration) to `app/core/` (media processing) and `app/db/` (SQLite). Edit console views, components, and Pinia stores in `frontend/src/`. Vite replaces `static/` on every build, so keep backend-owned assets in `app/assets/`.

## Local Development

Use Python 3.12+, uv, Node.js 24+, pnpm 11.22.0, and FFmpeg.

1. From the repository root, run `uv sync --frozen` to install backend and test dependencies.
2. From `frontend/`, run `pnpm install --frozen-lockfile`, then `pnpm run build` to build the console.
3. Copy `.env.example` to `.env` and configure Telegram credentials. Remove `PIKPAK_META_DIR` from `.env` to use the local `data/upload_meta` default, or set it to a writable directory; uploads over 512 KiB need to create metadata there. From the root, run `uv run python run.py` to serve the application at `http://127.0.0.1:8500`.
4. For frontend development, run `pnpm run dev` from `frontend/` alongside the backend. Vite proxies API and WebSocket requests to port 8500 by default. If `run.py` reports a different port, start Vite with `VITE_BACKEND_URL` set to that backend URL, for example `VITE_BACKEND_URL=http://127.0.0.1:8501 pnpm run dev` for port 8501.

## Coding Style

Use four spaces and snake_case for Python functions and modules. Ruff formats to a 120-character target. Run `uv run ruff format --check .`, `uv run python scripts/lint_ratchet.py`, and `uv run mypy`.

Use two spaces in Vue and TypeScript, PascalCase for components, and camelCase for functions. From `frontend/`, run `pnpm run format:check` (oxfmt), `pnpm run lint` (oxlint), and `pnpm run typecheck` (vue-tsc).

## Testing

- Place pytest cases in `tests/test_*.py` or the matching subsystem under `tests/`. Use the dummy credentials from `.github/workflows/test.yml` and run `uv run pytest -q -n auto -m "not benchmark" --cov=app`. CI requires 80% coverage across `app/` and 87% for `app/core/pipeline/`.
- Place Vitest cases beside the feature in `__tests__/*.test.ts`. Run `pnpm run test` from `frontend/`. Run opt-in Playwright and live Telegram suites serially.

## Commits and Pull Requests

Follow Conventional Commits, as in `feat(frontend): add Vue 3 management console`. Keep each PR focused. Use the PR template to explain the motivation, affected behavior, and checks run. Link related issues with `Closes #N` and include tests for new features. Update the README when API endpoints or environment variables change. Keep credentials, session files, and local databases out of commits.
