## Project Context
Showcase Project #1 `telemetry-lakehouse`: Zero-data-loss telemetry lakehouse running on a $0 local stack
(Docker Compose + LocalStack + Delta Lake 3.x + DuckDB `delta` + PostgreSQL + PostGIS).

## Scope
Assist with implementing and verifying the `telemetry-lakehouse` codebase under the constraints below.

## Commands & Checks
- Terraform init/validate (LocalStack): `terraform -chdir=terraform init -backend=false && terraform -chdir=terraform validate`
- Compose check: `docker compose config`
- Tests: `pytest`, `pytest -m integration` (container integration)
- Developer verification script (with optional container integration tests): `scripts/verify.sh [--integration]`

## Non-Negotiable Engineering Rules
- Enforce type hints on Python functions and explicit schemas on Spark/Delta writes; keep Bronze schema strict and isolate `mergeSchema` to Silver promotion.
- Use Delta Lake `MERGE INTO` for Silver reconciliation; never overwrite full tables blindly.
- Route invalid/malformed records to a DLQ Delta table rather than dropping silently.
- Use Liquid Clustering (`clusterBy`) for high-cardinality Gold layouts instead of legacy Hive partitioning.
- Never use `df.repartition(1)` in pipelines.
- Prohibit arbitrary Python UDFs; prefer PySpark native expressions.
- Avoid untyped Spark SQL strings when programmatic PySpark APIs fit.
- Do not commit secrets, `.env`, `.terraform/`, `*.tfstate*`, or local checkpoints.

## Working Agreement
- Inspect existing files before editing; state assumptions if a contract is ambiguous.
- Report exact commands run and their pass/fail output before claiming completion.
- Make small, checkpoint-friendly edits scoped to allowed paths; pause for confirmation before bulk refactors or destructive commands.

## File Editing & Checkpoint Compatibility
- **Native tools only:** Use native file-edit tools (`Edit` / `Write` or equivalent) to create or modify files. Never use shell file-mutation commands (`sed`, `awk`, `python`, `echo >`, `cat <<EOF`, `mv`, `cp`, `rm`) to alter file contents or move/delete tracked files, because shell mutations bypass checkpoint/rewind tracking.
- **Foreground edits only:** Do not delegate file edits to background subagents or background skills.
- **Canonical paths:** Never edit through symlinks or hard links.

## Git & Shell Boundaries
- Never run `git` commands; leave staging, branching, commits, and pushes to the human operator.
- Assume `Bash` requires explicit approval; propose exact verification commands to run or approve.