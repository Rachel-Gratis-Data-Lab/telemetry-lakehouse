#!/usr/bin/env bash
# Project verification.
#
#   scripts/verify.sh                 Fast, container-free checks: pytest (unit +
#                                     local Delta smoke), ruff, mypy.
#   scripts/verify.sh --integration   Fast checks, then start kafka + rustfs +
#                                     postgres via docker compose, load .env,
#                                     and run `pytest -m integration`.
#
# Requires: .venv with `uv pip install -e '.[dev]'` and a JDK 17 on PATH.
set -euo pipefail

usage() {
  sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
}

integration=false
for arg in "$@"; do
  case "$arg" in
    --integration) integration=true ;;
    -h|--help) usage; exit 0 ;;
    *) echo "verify.sh: unknown argument '$arg'" >&2; usage >&2; exit 2 ;;
  esac
done

cd "$(dirname "$0")/.."

echo "==> pytest (unit + local Delta smoke)"
.venv/bin/pytest
echo "==> ruff"
.venv/bin/ruff check src tests scripts
echo "==> mypy"
.venv/bin/mypy src tests scripts

if [[ "$integration" == true ]]; then
  if [[ ! -f .env ]]; then
    echo "verify.sh: .env not found; create it with: cp .env.example .env" >&2
    exit 1
  fi

  echo "==> docker compose: kafka + rustfs + postgres (healthy) + bucket init"
  docker compose up -d --wait kafka rustfs postgres
  docker compose run --rm rustfs-bucket-init

  echo "==> pytest -m integration (with .env loaded)"
  set -a
  # shellcheck source=/dev/null
  source .env
  set +a
  .venv/bin/pytest -m integration

  echo "Note: kafka, rustfs and postgres are left running; stop with: docker compose stop kafka rustfs postgres"
fi

echo "==> verify.sh: all checks passed"
