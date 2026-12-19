"""Prefect backfill flow for the Go rpcstream engine.

Self-contained: no imports from the (removed) Python `rpcstream` package.
It resolves a date range to block numbers via eRPC JSON-RPC, then shells
out to the Go binary (`/usr/local/bin/rpcstream` by default).

Pick the range by blocks OR by dates (exactly one pair):
  from_block / to_block: integer block numbers, inclusive.
  from_date / to_date:   "YYYY-MM-DD" UTC days, inclusive.

entities is optional: null/empty backfills every entity configured in
pipeline.yaml; an explicit list (e.g. ["token_transfer"]) restricts the
backfill to those entities via the Go binary's --entity flag.

The Go engine handles sinks/recovery itself; this flow only orchestrates.
"""

from __future__ import annotations

import json
import os
import subprocess
import urllib.request
from datetime import datetime, timezone

from prefect import flow, get_run_logger, task


def _go_binary() -> str:
    cand = os.getenv("GO_BINARY", "/usr/local/bin/rpcstream")
    if os.path.isfile(cand) and os.access(cand, os.X_OK):
        return cand
    raise RuntimeError(f"Go rpcstream binary not found at {cand} (set GO_BINARY)")


def _load_yaml(path: str) -> dict:
    try:
        import yaml  # prefect image ships pyyaml
        with open(path) as f:
            return yaml.safe_load(f) or {}
    except Exception:
        return {}


def _erpc_full_url() -> str:
    """Build the eRPC endpoint Go uses: {base}/{project}/{chain_type}/{chain_id}.

    Accepts an explicit ERPC_RPC_URL override. Otherwise derives the suffix
    from pipeline.yaml (erpc.project_id, chain.name/network) and
    chain_profiles.yaml (name+network -> chain_uid like evm:1).
    """
    override = os.getenv("ERPC_RPC_URL")
    if override:
        return override.rstrip("/")
    base = os.getenv("ERPC_BASE_URL", "http://localhost:4000").rstrip("/")
    cfg = _load_yaml(os.getenv("PIPELINE_CONFIG", "/app/pipeline.yaml"))
    project = (cfg.get("erpc") or {}).get("project_id") or "main"
    chain = cfg.get("chain") or {}
    name = str(chain.get("name") or "").lower()
    network = str(chain.get("network") or "").lower()
    profiles_path = os.getenv(
        "CHAIN_PROFILES_PATH", "/app/chain_profiles.yaml"
    )
    chain_uid = ""
    for entry in (_load_yaml(profiles_path).get("chains") or []):
        meta = entry.get("meta") or {}
        if (
            str(meta.get("chain_name", "")).lower() == name
            and str(meta.get("network", "")).lower() == network
        ):
            chain_uid = str(meta.get("chain_uid") or "")
            break
    if not chain_uid or ":" not in chain_uid:
        raise RuntimeError(
            f"cannot resolve chain_uid for {name}/{network}; set ERPC_RPC_URL"
        )
    chain_type, chain_id = chain_uid.split(":", 1)
    return f"{base}/{project}/{chain_type}/{chain_id}"


def _rpc(base_url: str, method: str, params: list) -> object:
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(
        base_url, data=payload, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        body = json.loads(resp.read())
    if "error" in body:
        raise RuntimeError(f"{method} failed: {body['error']}")
    return body["result"]


def _block_timestamp(base_url: str, block: int) -> int:
    blk = _rpc(base_url, "eth_getBlockByNumber", [hex(block), False])
    return int(blk["timestamp"], 16)


def _resolve_date(base_url: str, day: str, *, is_end: bool) -> int:
    """Binary-search the first block whose timestamp >= day (or last <= day)."""
    target = int(
        datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()
    )
    lo = 0
    hi = int(_rpc(base_url, "eth_blockNumber", []), 16)
    while lo < hi:
        mid = (lo + hi) // 2
        ts = _block_timestamp(base_url, mid)
        if ts < target:
            lo = mid + 1
        else:
            hi = mid
    if is_end:
        # end of day: last block with timestamp < next day midnight
        next_day = target + 86400
        lo2, hi2 = lo, int(_rpc(base_url, "eth_blockNumber", []), 16)
        while lo2 < hi2:
            mid = (lo2 + hi2) // 2
            if _block_timestamp(base_url, mid) < next_day:
                lo2 = mid + 1
            else:
                hi2 = mid
        return max(lo, lo2 - 1)
    return lo


def _resolve_range(
    base_url: str,
    from_block: int | None,
    to_block: int | None,
    from_date: str | None,
    to_date: str | None,
) -> tuple[int, int]:
    block_mode = from_block is not None and to_block is not None
    date_mode = from_date is not None and to_date is not None
    if block_mode == date_mode:
        raise ValueError("pick exactly one range: (from_block,to_block) or (from_date,to_date)")
    if block_mode:
        assert from_block is not None and to_block is not None
        if from_block > to_block:
            raise ValueError("from_block must be <= to_block")
        return from_block, to_block
    assert from_date is not None and to_date is not None
    return (
        _resolve_date(base_url, from_date, is_end=False),
        _resolve_date(base_url, to_date, is_end=True),
    )


@task(retries=2, retry_delay_seconds=60, retry_jitter_factor=0.5)
def run_backfill_task(
    config_path: str,
    from_block: int,
    to_block: int,
    entities: list[str],
    workers: int,
) -> dict:
    go_bin = _go_binary()
    logger = get_run_logger()
    cmd = [
        go_bin,
        "--config", config_path,
        "run-backfill",
        "--from", str(from_block),
        "--to", str(to_block),
        "--workers", str(workers),
    ]
    if entities:
        cmd += ["--entity", ",".join(entities)]
    logger.info("go backfill: %s", " ".join(cmd))
    logger.info("entities=%s", ",".join(entities) if entities else "all (pipeline.yaml)")
    subprocess.run(cmd, check=True)
    return {
        "from_block": from_block,
        "to_block": to_block,
        "entities": entities,
        "block_count": to_block - from_block + 1,
        "engine": "go",
    }


@flow(name="chainlake-backfill", log_prints=True)
def backfill(
    from_block: int | None = None,
    to_block: int | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
    entities: list[str] | None = None,
    workers: int = 4,
) -> dict:
    logger = get_run_logger()
    erpc_url = _erpc_full_url()
    logger.info("eRPC endpoint for date resolution: %s", erpc_url)
    raw_entities = entities
    if isinstance(raw_entities, str):
        raw_entities = raw_entities.split(",")
    entity_list = [e.strip() for e in (raw_entities or []) if isinstance(e, str) and e.strip()]
    fb, tb = _resolve_range(erpc_url, from_block, to_block, from_date, to_date)
    logger.info(
        "backfill range resolved: blocks %d..%d (%d blocks), entities=%s",
        fb, tb, tb - fb + 1, ",".join(entity_list) if entity_list else "all (pipeline.yaml)",
    )
    config_path = os.getenv("PIPELINE_CONFIG", "/app/pipeline.yaml")
    return run_backfill_task(config_path, fb, tb, entity_list, workers)
