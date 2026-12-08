"""Prefect backfill flow: bounded historical ingestion into any sink.

Two equivalent ways to pick the range (exactly one required):
  block range:  from_block=... to_block=...
  date range:   from_date="2026-12-06" to_date="2026-12-06"  (UTC days)

Date ranges are resolved to block numbers with a binary search over
eth_getBlockByNumber against the worker's eRPC endpoint, so the engine
itself always sees plain block cursors. The sink (kafka | parquet_s3 |
databricks) comes from the worker environment, exactly like a manual run.

A/B switch:
  USE_GO=1  → subprocess to Go binary (/app/rpcstream or $GO_BINARY)
  USE_GO=0  → original Python run_ingest (reference)
Set via worker env:  USE_GO=1  (default after Go cutover).
"""

from __future__ import annotations

import os
import shutil
import subprocess

from prefect import flow, get_run_logger, task

from rpcstream.cli.common import default_config_path
from rpcstream.utils.block_range import resolve_range

DEFAULT_ENTITIES = ["block", "transaction", "log", "token_transfer"]


def _go_binary() -> str | None:
    cand = os.getenv("GO_BINARY", "/app/rpcstream")
    if os.path.isfile(cand) and os.access(cand, os.X_OK):
        return cand
    # also try host-built binary when running outside Docker
    for p in ["/tmp/opencode/bin/rpcstream", shutil.which("rpcstream") or ""]:
        if p and os.path.isfile(p) and os.access(p, os.X_OK):
            return p
    return None


@task(retries=2, retry_delay_seconds=60, retry_jitter_factor=0.5)
def run_backfill_task(
    config_path: str,
    from_block: int,
    to_block: int,
    entities: list[str],
) -> dict:
    use_go = os.getenv("USE_GO", "1").strip().lower() not in ("0", "false", "no")
    go_bin = _go_binary() if use_go else None
    logger = get_run_logger()
    if use_go and go_bin:
        logger.info("backfill via Go: %s run-backfill --from %d --to %d --workers 4", go_bin, from_block, to_block)
        # Go's run-backfill honours PIPELINE_CONFIG/SINK_TYPE/ERPC_BASE_URL from env,
        # and checkpoint isolation is handled by the worker's S3_CHECKPOINT_PATH.
        cmd = [go_bin, "--config", config_path, "run-backfill", "--from", str(from_block), "--to", str(to_block), "--workers", "4"]
        # entities are driven by pipeline.yaml; log for observability
        logger.info("entities=%s (via pipeline.yaml)", ",".join(entities))
        subprocess.run(cmd, check=True)
    else:
        if use_go:
            logger.warning("USE_GO=1 but Go binary not found at %s, falling back to Python", os.getenv("GO_BINARY", "/app/rpcstream"))
        from rpcstream.cli.ingest import run_ingest

        run_ingest(
            config_path=config_path,
            from_value=from_block,
            to_value=to_block,
            entity=entities,
            engine_concurrency=None,
        )
    return {
        "from_block": from_block,
        "to_block": to_block,
        "entities": entities,
        "block_count": to_block - from_block + 1,
        "engine": "go" if (use_go and go_bin) else "python",
    }


@flow(name="chainlake-backfill", log_prints=True)
def backfill(
    from_block: int | None = None,
    to_block: int | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
    entities: list[str] | None = None,
) -> dict:
    """Bounded historical ingestion. Pick a range by blocks OR by dates.

    - from_block / to_block: integer block numbers, inclusive.
    - from_date / to_date: "YYYY-MM-DD" UTC days, inclusive; resolved to
      block numbers against the worker's eRPC endpoint.
    - entities: e.g. ["block", "transaction", "log", "token_transfer"].
    """
    logger = get_run_logger()
    erpc_base = os.getenv("ERPC_BASE_URL", "http://localhost:4000").rstrip("/")
    entity_list = list(entities) if entities else list(DEFAULT_ENTITIES)
    fb, tb = resolve_range(
        from_block=from_block,
        to_block=to_block,
        from_date=from_date,
        to_date=to_date,
        erpc_base_url=erpc_base,
    )
    logger.info(
        "backfill range resolved: blocks %d..%d (%d blocks), entities=%s",
        fb,
        tb,
        tb - fb + 1,
        ",".join(entity_list),
    )
    config_path = os.getenv("PIPELINE_CONFIG", default_config_path())
    return run_backfill_task(
        config_path=config_path,
        from_block=fb,
        to_block=tb,
        entities=entity_list,
    )
