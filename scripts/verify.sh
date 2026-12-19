#!/usr/bin/env bash
set -euo pipefail

.venv/bin/pytest
.venv/bin/ruff check src tests
.venv/bin/mypy src tests