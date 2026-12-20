# Parquet Micro-Batch Write and Recoverable Commit Protocol

The object-store sinks (`parquet_s3` / `databricks` / `databricks_volume`) no longer flush one tiny
file per block or per checkpoint tick. They now use **Parquet + Snappy micro-batches**: a batch is
triggered by the max flush interval or when buffered data reaches the target file size. The batch is
first written to temporary objects, then atomically published to final Hive keys, and only then
advances the checkpoint. The Kafka realtime path (`sink: kafka`) is unchanged.

## 1. Parameters and Configuration

| Parameter | Value |
| --- | --- |
| Max Flush Interval | 5 minutes (`interval_seconds: 300`) |
| Target Parquet file size | 128–256 MB (`target_file_size_mb`, default 128) |
| Max file size | 512 MB (`max_file_size_mb` hard cap) |
| Buffered payload budget | 32 MB (`max_buffer_bytes_mb`, estimated payload bytes across all entities) |
| Flush condition | Max interval reached OR buffered payload budget reached OR buffered data reaches target file size |
| File format | Parquet + Snappy |
| File naming | `part-<first>-<last>.parquet` (zero-padded 10-digit cursor range as deterministic ID; multi-chunk `part-<first>-<last>-p000.parquet`) |
| File write | Write all temp Parquet files locally under `<checkpoint dir>/staging/<prefix>/_staging/<batch-id>/... (for Databricks prefix is empty)` on the persistent volume, then publish each final object atomically (`PutObject` for S3, `PUT ?overwrite=true` for Databricks) and delete the local temp files. SeaweedFS/S3 and the Databricks Volume store only final Parquet files and `_checkpoint/checkpoint.json` |

Recommended configuration (`sink:` accepts either a scalar or a mapping with an inline `flush` policy):

```yaml
sink:
  type: databricks_volume
  flush:
    interval_seconds: 300
    target_file_size_mb: 128
    max_file_size_mb: 512
    max_buffer_bytes_mb: 32
    flush_on_shutdown: true
```

`parquet_s3` example:

```yaml
sink:
  type: parquet_s3
  flush:
    interval_seconds: 300
    target_file_size_mb: 128
    max_file_size_mb: 512
    max_buffer_bytes_mb: 32
    flush_on_shutdown: true
```

The same `flush:` block can also be placed at root level (shared by all object sinks), under
`s3.flush:`, or under `databricks.flush:`. Precedence (low to high):

1. Legacy flat fields `flush_interval_sec` / `flush_max_rows` / `flush_max_blocks` (kept for backward compatibility)
2. Root-level `flush:`
3. `s3.flush:` / `databricks.flush:`
4. Inline `sink.flush:`

Defaults: `interval_seconds=300`, `target_file_size_mb=128` (recommended 128–256 and must not exceed
`max_file_size_mb`), `max_file_size_mb=512`, `max_buffer_bytes_mb=32`, `flush_on_shutdown=true`.
`max_buffer_bytes_mb` caps the estimated buffered payload across all entities (a conservative size
estimate, not a strict Go heap guarantee); it flushes when reached and counts in-flight batches for
backpressure. Rows are buffered in a compact column-aligned layout instead of per-row Go maps, and
Parquet encoding streams rows through a reused scratch row rather than materializing the whole
batch.
Sink aliases normalized: `databricks_volume` / `databricks-volumes` / `databricks_volumes` -> `databricks`;
`s3` / `parquet` / `parquet-s3` -> `parquet_s3`.

### Memory budget accounting and bounds

`max_buffer_bytes_mb` (default 32) is a soft **estimated buffered payload** budget measured by
`estimateRowBytes` across active compact entity buffers plus `inflightBytes` for the serialized
flush/pending batch. It is not a strict Go heap/RSS limit: actual process memory also includes Go
string/interface overhead, slice spare capacity, journal metadata, Parquet writer/compressor page
buffers, and temporary encoding allocations.

Budget checks and appends are performed under the sink mutex. Because a `Send` call accepts its
entire per-cursor `rows` slice atomically before triggering a flush, the worst-case active-buffer
overshoot is bounded by one `Send` batch per concurrent engine worker (engine workers are bounded by
`erpc.inflight.max_inflight`, default 20) plus the active budget. While one batch is flushing or
retained as pending, new rows can refill up to the same budget and then either wait for
`inflightBytes` to drain or block on the serialized flush. Failed pending batches remain accounted
for and are retried with bounded exponential backoff (1s -> 2s -> ... -> 30s) by the sink
maintenance loop, independent of new incoming rows. Correctness and checkpoint durability take
priority over the nominal budget; the budget never drops rows.

## 2. Triggers and File Splitting

A micro-batch is triggered by any of the following (`internal/storage/sink.go`):

- **Max interval**: `flushLoop` calls `FlushAll` every `interval_seconds` (default 300s).
- **Buffered payload budget**: when the accumulated estimated buffered bytes across all entities
  reach `max_buffer_bytes_mb` (default 32MB), `Send` triggers a flush immediately; while an
  in-flight flush retains memory, new rows wait for the budget to drain (backpressure).
- **Target file size**: when the accumulated estimated buffered bytes reach
  `target_file_size_mb` (default 128MB), `Send` triggers a flush immediately. After encoding, the
  actual Parquet bytes are split against the `max_file_size_mb` (512MB) hard cap; a single
  pathological row larger than the cap is emitted alone (never dropped). The target can be tuned in
  the 128–256MB range.
- **Optional safety/legacy triggers**: explicitly configured `max_buffer_records` / `max_rows` /
  `max_blocks` still act as extra thresholds. When unset they do not trigger flushes (the default
  in-memory row cap is only a safety bound).
- **Graceful shutdown**: with `flush_on_shutdown=true`, `Close()` flushes the tail and advances the
  checkpoint before the process exits; set it to `false` to skip.

### Encoding and File Layout

- **Parquet + Snappy**: `EncodeRows` writes with
  `parquet.NewWriter(..., parquet.Compression(&parquet.Snappy))`; every column chunk uses `SNAPPY`.
  Business entity schemas add the `chain_uid` string column while preserving all existing entity
  columns and types.
- The Hive layout is unchanged:

```
{prefix}/chain=<chain>-<network>/entity=<entity>/event_date=<YYYY-MM-DD>/part-<first>-<last>.parquet
```

- **`chain_uid` row identity**: every business Parquet entity (`block`, `transaction`, `log`,
  `receipt`, `trace`, `token_transfer`) carries a non-null string column `chain_uid` resolved from
  the active V3 chain profile (`runtime.ChainUID`, for example `evm:1`, `evm:56`, `evm:8453`).
  The storage sink stamps it at the shared `Send` boundary before buffering/spooling, so compact
  buffers, spool Parquet chunks, retries, backfills, reorg replays, and both the S3 and Databricks
  Volume sinks preserve the same value. Missing runtime UID fails startup validation (and a
  missing/blank row value fails encoding) instead of emitting null/ambiguous data. Kafka Avro
  schemas and the `_dlq` system schema are unchanged.
- **Directory partitions are organizational, not row identity**: `chain=<slug>/entity=.../
  event_date=...` path segments remain useful for Hive-style file pruning and organization, but
  they are not the authoritative cross-chain row key (and network-scoped Databricks volumes may
  omit the `chain=` level). Downstream models should join facts and chain metadata using the
  row-level `chain_uid` column (available in chain metadata seeds `/ exports`; RPCStream itself
  has no dbt/Strata dependency).
- Rows are first grouped by `event_date` derived from `block_timestamp` (fallback: buffer start
  time), so the partition does not change when a flush crosses midnight.
- Rows are stably sorted by cursor before encoding, so replaying the same range produces the same
  content and order.
- The filename range (`part-0000000100-0000000199.parquet`) is the deterministic ID: rerunning the
  same backfill range or replaying the same block range lands on the same final object key and
  overwrites it atomically, keeping reruns idempotent (downstream bronze also dedupes on
  `(block_number, id)`).
- When one date group is split into multiple chunks, a `-p000` / `-p001` suffix is appended before
  `.parquet`.
- Only rows at or below the contiguous watermark (`SetWatermarkSource` injects `wm.Cursor`) are
  committed; out-of-order completed cursors stay buffered until the watermark advances. The
  checkpoint never passes uncommitted data.

## 3. Commit Protocol (Two-Phase: Write All Temp Files, Then Publish Atomically)

Each batch runs under the serialized `flushMu` in this fixed order:

1. **Snapshot and detach**: read the contiguous watermark as `TargetCursor` and take rows with
   `cursor <= TargetCursor` from each entity buffer; rows above it stay buffered. If a previous
   batch is still `pending` or a local journal exists, finish/recover it first so batches never
   overlap.
2. **Encode**: encode Parquet+Snappy per entity/event_date, pre-split around `target_file_size_mb`,
   split chunks against the `max_file_size_mb` hard cap, and compute each object's SHA-256.
3. **Generate internal batch ID + write journal** (`<checkpoint path>.journal`): write locally
   with `tmp + fsync + rename`, recording the batch ID, `target_cursor`, and each object's
   `entity / temp_key / final_key / rows / first / last / sha256 / committed`. If the journal write
   fails, all rows are requeued and an error is returned without any upload. The internal batch ID
   (UTC timestamp + in-process sequence) is used only for staging paths and journal metadata; the
   final filename remains the deterministic cursor range.
4. **Phase 1 — write ALL temporary files**: write every object to the local persistent staging
   directory `<checkpoint dir>/staging/<prefix>/_staging/<batch-id>/... (for Databricks prefix is empty)` (for example
   `/app/data/staging/_staging/<batch-id>/...`). Nothing is uploaded to S3 or Databricks yet. No
   final Hive partition object is published until every temp file exists. If any staging write
   fails, this attempt's local temp files are aborted, the journal/pending batch is retained, and
   an error is returned.
5. **Phase 2 — publish final objects atomically**:
   - S3: one complete `PutObject` publishes the local temp file bytes to the final range key
     (S3 object writes are atomic: readers see either the old object or the complete new one), then
     the local temp file is deleted.
   - Databricks Volume: one complete `PUT ...?overwrite=true` of the local temp file bytes to the
     final path, then delete the local temp file.
   - No `_staging/` objects are ever written to S3/SeaweedFS or to the Databricks Volume.
6. **Record progress**: after each published object, mark `committed=true` in the journal and
   persist it. On failure, persist the successful objects, return an error, and keep the batch as
   `pending` for the next flush retry.
7. **Advance checkpoint**: after every object is published, atomically write the local checkpoint
   (the authoritative commit point, `tmp + rename`), then PUT the checkpoint mirror to
   `_checkpoint/checkpoint.json` in object storage. Delete the journal only after the local
   checkpoint succeeds. A mirror failure is only logged and retried by the next checkpoint or
   recovery; the local checkpoint remains authoritative, while the mirror is a fallback if the local
   volume is lost.
8. **Finish**: remove the journal, clear `pending`, and emit the fire-and-forget Kuma push.

### Recovery State Machine (`recoverJournal`)

Runs when `Start()` or the next `flushLocked` sees a journal:

- **Pass 1 — verify the whole batch is recoverable before publishing anything**:
  - objects already marked `committed=true` -> skip;
  - local staging temp file exists -> mark for promotion (publish final key);
  - staging missing but final object exists with SHA-256 matching the journal -> treat as already
    committed, do not re-upload;
  - none of the above (for example Phase 1 only staged part of the batch) -> the batch is
    **unrecoverable**: abort all local staging files, delete the journal, **do not advance the
    checkpoint**, and let the source replay from the old checkpoint.
- **Pass 2 — execute recovery**: promote staged objects one by one (overwriting the old final
  object) or mark checksum-verified final objects, updating the journal after each object; when all
  objects are done, advance `TargetCursor` (local checkpoint + mirror) and remove the journal.
- Transient recovery errors (network/storage blips) keep the journal and return an error so the next
  flush retries; unrecoverable batches are never marked complete, and Phase 1 partial writes are
  never published to final partitions.

## 4. Failure Scenarios

| Scenario | Protocol behavior |
| --- | --- |
| **Process exits abnormally during flush** | The journal is persisted before the first upload. Crash in Phase 1 (not all local temp files written) -> no final object is published; restart discards the whole batch, cleans local staging, and replays from the old checkpoint. Crash before/during Phase 2 (all local temp files present) -> restart verifies and publishes all final objects from local temp files; already published objects are skipped by SHA-256 / `committed`. |
| **File upload succeeds but checkpoint update fails** | Final objects are already atomically published while the journal remains with `committed=true` (local temp files are already removed). Retry or restart verifies each final object's SHA-256 and only finishes writing the checkpoint (local + mirror); Parquet is not re-uploaded. The recovery point is never lost before the checkpoint advances. |
| **Checkpoint update succeeds but file upload fails** | The protocol order enforces "finish and publish all objects before writing the checkpoint", so a checkpoint can never advance past an uncommitted object. Any Phase 1/Phase 2 failure blocks checkpoint advancement; a batch without complete temp files leaves no final object. |
| **Duplicate blocks after restart** | The checkpoint is monotonic (`cursor <= lastCheckpoint` is skipped); journal recovery avoids re-uploading/duplicating the same batch; the deterministic range filename (`part-<first>-<last>.parquet`) makes replaying the same range overwrite the same object. If replay splits chunks differently, downstream bronze dedupes on `(block_number, id)` as documented. |
| **Reorg block replacement** | `event_date` comes from the block timestamp and rows are deterministically sorted/encoded; replacement batches write the same range key and atomically overwrite via staged promotion/CopyObject/PUT, so readers never see a mixed old/new file. Recovery verifies SHA-256 so a stale reorg final object is not mistaken for the new batch. |
| **Duplicate submission of the same batch** | `flushMu` serializes timer/size/shutdown/checkpoint flush paths, so one buffer cannot be detached twice; a completed `pending` batch is cleared and its journal removed; repeated `SendCheckpoint` with an unchanged checkpoint and empty buffer is idempotent; temp/final keys for a batch are fixed in the journal, so retries and recovery reuse the same names. |

## 5. Tests and Verification

### Unit Tests (no Docker required)

- `internal/config/flush_test.go`: inline `sink` mapping flush, `databricks_volume` normalization,
  precedence and explicit `flush_on_shutdown: false`, legacy flat-field compatibility, new defaults
  (300s/128MB/512MB).
- `internal/storage/microbatch_test.go`:
  - timer flush + checkpoint (`TestMicroBatchTimeFlush`)
  - encoded size split and chunk suffix (`TestMicroBatchSizeBasedFlushSplitsFiles`)
  - optional `max_buffer_records` trigger (`TestMicroBatchMaxBufferRecordsTriggersFlush`)
  - `flush_on_shutdown` true/false (`TestFlushOnShutdown`)
  - checkpoint failure retry without re-upload (`TestCheckpointFailureRetriesWithoutReupload`)
  - upload failure does not advance checkpoint (`TestUploadFailureDoesNotAdvanceCheckpoint`)
  - crash recovery: checkpoint only / promote staged / discard missing staged
    (`TestRecoverJournalAfterCrashBeforeCheckpoint`,
    `TestRecoverJournalPromotesStagedAfterCrash`,
    `TestRecoverJournalMissingStagedDiscards`)
  - concurrent flush submits once (`TestConcurrentFlushSubmitsBatchOnce`)
  - reorg replay overwrites the same range key (`TestReorgReplacementOverwritesSameRangeKey`)
  - Phase 1 partial staging failure publishes nothing and replay recovers
    (`TestRestartPartialUploadDiscardsAndReplayIsIdempotent`)
  - stale final object with mismatched checksum does not advance checkpoint
    (`TestRecoverStaleFinalChecksumMismatchDiscards`)
  - duplicate checkpoint is idempotent (`TestDuplicateSendCheckpointIsIdempotent`)
  - Parquet + Snappy compression check (`TestParquetUsesSnappyCompression`)
- `internal/storage/databricks_microbatch_test.go`: under a mock Databricks Files API,
  local temp-file staging (asserting zero `_staging` requests reach the Databricks Volume),
  Commit/Stat/Get, interrupted checkpoint recovery without re-uploading Parquet, and
  `CommitStaged` atomic overwrite of an old object.

### Docker E2E (real SeaweedFS S3)

Test code: `test/e2e/e2e_test.go`; runner script: `test/e2e/run.sh`; test notes:
`test/e2e/README.md`. The script builds `seaweedfs-local:latest` from `docker/seaweed` if the local
image is missing, starts an isolated SeaweedFS container (random port, temporary data dir), and
exercises real S3 API reads/writes.

```bash
# One-shot run (verified in the current WSL + Docker environment)
./test/e2e/run.sh

# Equivalent manual command
RPCSTREAM_E2E_DOCKER=1 go test ./test/e2e -count=1 -v -timeout 10m
```

E2E cases:

1. `micro_batch_commit_checkpoint_and_mirror`: one micro-batch writes 1 Snappy Parquet object named
   with its cursor range, leaves no local staging files and no remote `_staging/` objects, writes
   local + mirror checkpoints at the target cursor, and removes the journal.
2. `crash_recovery_promotes_staged_and_overwrites_stale_final`: simulated crash state (journal +
   staged temp + stale final object); restart promotes staging over the stale final object,
   advances the checkpoint, and cleans staging.
3. `checkpoint_failure_keeps_journal_and_recovers_without_reupload`: object publish succeeds but
   local checkpoint write fails; the journal remains and the checkpoint does not advance; restart
   only completes the checkpoint without re-uploading objects.
4. `reorg_replacement_overwrites_same_range_object`: replaying a replaced block overwrites the
   same range key (`part-0000000050-0000000050.parquet`) so one object remains with the new hash.
5. `upload_failure_does_not_advance_checkpoint_and_recovers`: real S3 publish failure injection;
   the checkpoint does not advance and the journal remains; restart promotes staging and completes
   the checkpoint.
6. `restart_duplicate_block_replay_overwrites_same_key`: replaying the same block after restart
   overwrites one range object with one row (Snappy).
7. `TestE2ECLIDockerS3MicroBatchAndShutdownFlush/backfill_commits_one_micro_batch_and_checkpoint`:
   real CLI `run-backfill --from 100 --to 102` with the 300s/128MB/512MB config emits exactly one
   micro-batch file (`part-0000000100-0000000102.parquet`, 3 rows, Snappy), checkpoint cursor=102,
   mirror consistent.
8. `TestE2ECLIDockerS3MicroBatchAndShutdownFlush/realtime_shutdown_flushes_before_interval`:
   real CLI `run` writes nothing before the 300s interval and no size trigger fires; SIGTERM triggers
   `flush_on_shutdown`, writes `part-0000000100-0000000100.parquet` (Snappy), and advances the
   checkpoint to 100.

See `./test/e2e/run.sh` output for current timings.

## 6. Where Buffered and Temporary Data Lives (How to Inspect)

Temporary storage is local for both sinks:

- **S3 (`parquet_s3`)**: rows and encoded Parquet bytes are in process memory; Phase 1 writes
  temporary Parquet files to the local persistent checkpoint volume under
  `<checkpoint dir>/staging/<prefix>/_staging/<batch-id>/... (for Databricks prefix is empty)`, then Phase 2 publishes final keys with one
  atomic `PutObject` and deletes the local temp file. Nothing is written under `_staging/` in
  SeaweedFS/S3.
- **Databricks (`databricks` / `databricks_volume`)**: the same local temp files under
  `<checkpoint dir>/staging/<prefix>/_staging/<batch-id>/... (for Databricks prefix is empty)`, then one atomic `PUT ?overwrite=true` to the
  final path and local temp cleanup. Nothing is written under `_staging/` in the Databricks Volume.

SeaweedFS/S3 and the Databricks Volume only contain final Parquet files and
`_checkpoint/checkpoint.json` (plus control/demo files created externally). Data exists in these
places:

1. **Process memory (in the rpcstream container)**
   - Incoming rows are buffered per entity in `Sink.buffers` as `map[string]any` rows.
   - On flush, `EncodeRows` encodes the rows into a `bytes.Buffer` (Parquet + Snappy) in memory.
   - `EncodeChunks` may hold multiple encoded chunk byte slices in memory until published.
   - This is why `target_file_size_mb` / `max_buffer_records` bound memory; inspect via container
     metrics or debug logs, not a file on disk.

2. **Local persistent volume**
   - Journal: `<checkpoint path>.journal` (for example `/app/data/checkpoint.json.journal`).
   - Checkpoint: `/app/data/checkpoint.json` (mirrored to `_checkpoint/checkpoint.json`).
   - Local staging: `<checkpoint dir>/staging/<prefix>/_staging/<batch-id>/... (for Databricks prefix is empty)` (temp Parquet files only
     while a flush is in flight or awaiting recovery; deleted after final publish or abort).
   - In docker compose these live on the `rpcstream_rpcstream-data` volume. The journal is written
     before Phase 1 writes and deleted only after the checkpoint is committed, so it exists only
     during an in-flight flush or after a failure/restart.
   - The image is distroless (no shell). Inspect the volume from the host (prefer direct volume
     inspection over `docker cp` to avoid nested snapshot folders):
     ```bash
     docker run --rm -v rpcstream_rpcstream-data:/data alpine sh -c 'ls -la /data && cat /data/checkpoint.json'
     # If a journal is currently present (in-flight or failed batch):
     docker run --rm -v rpcstream_rpcstream-data:/data alpine cat /data/checkpoint.json.journal
     # Local staging temp files, if any:
     docker run --rm -v rpcstream_rpcstream-data:/data alpine find /data/staging -type f 2>/dev/null
     ```
     Note: `docker cp rpcstream:/app/data ./rpcstream-data-snapshot` copies the contents of `data`
     into the destination when the destination does not exist, but copies a `data/` subfolder inside
     it when the destination already exists. Running it twice creates duplicate snapshot folders
     (host-side artifact only; the volume itself is flat under `/data`). Multiple `*-checkpoint.json`
     files exist only because separate backfill demo runs used `CHECKPOINT_PATH`.

3. **Object storage (final objects only)**
   - SeaweedFS/S3 and the Databricks Volume only hold final Parquet objects under
     `chain=.../entity=.../event_date=.../part-<first>-<last>.parquet` and the checkpoint mirror
     `_checkpoint/checkpoint.json`. The implementation never writes `_staging/` to remote storage.
   - `raw/_staging` in an existing SeaweedFS bucket is safe to delete (it may contain only empty
     directories left by older builds).
   - To observe a temp file, inspect the local staging directory while a flush is in flight or
     trigger a publish failure (temp files remain for restart recovery).

### Checkpoint Visibility vs. Realtime Logs

`engine.processed` is logged per block as soon as fetch + sink enqueue completes; the sink
acknowledges enqueue immediately and keeps rows in memory. The durable checkpoint is only updated
at a micro-batch boundary (every 5 minutes, at target size, or on shutdown): local
`/app/data/checkpoint.json` is written first, then the mirror `_checkpoint/checkpoint.json` is
uploaded. Therefore logs advance in realtime while both local and object-store checkpoints lag by up
to one flush interval (the in-memory watermark advances per block, but the durable checkpoint does
not). On restart, the local checkpoint is authoritative and blocks after it are replayed; deterministic
range filenames overwrite the same final objects.

Debug logging: set `RPCSTREAM_STORAGE_DEBUG=1` (and `logLevel: debug`) in the container to see
`storage.staging`, `storage.flushed`, `storage.journal_recovered`, and related events in
`docker compose logs -f rpcstream`.

## 7. Local Docker SeaweedFS Inspection

`docker-compose.yml` uses `docker/seaweed`: S3 is at `http://localhost:9000`, the Filer browser is
at `http://localhost:8888`, and data lands in bucket `lakehouse` under `raw/chain=...`.

```bash
# Rebuild the rpcstream image and start the stack
docker compose --profile s3 up -d --build
# In this environment the default remote eRPC is unreachable; use the compose-local eRPC:
ERPC_BASE_URL=http://localhost:4000 docker compose --profile s3 up -d --no-build

# Browser: http://localhost:8888/buckets/lakehouse/raw/chain=ethereum-mainnet/
# S3 endpoint http://localhost:9000, bucket lakehouse, key/secret minioadmin/minioadmin
docker compose logs -f rpcstream
```

## 8. Kubernetes Graceful Shutdown

On SIGTERM/SIGINT, `signal.NotifyContext` cancels the run context and the process performs:

1. **Stop accepting new cursors**: the realtime tracker/planner loop and the backfill dispatcher
   stop taking new blocks. An in-flight RPC fetch is canceled by the same context; that cursor is
   not checkpointed and will be replayed on restart.
2. **Flush the current micro-batch**: `RunRealtime`/`RunBackfill` return after all worker activity
   stops, then `FlushCheckpoint` runs with a background context (independent of the canceled run
   context) to:
   - encode buffered rows into Parquet + Snappy,
   - write all local staging temp files on the persistent checkpoint volume,
   - atomically publish final objects (`PutObject` for S3 / `PUT ?overwrite=true` for Databricks),
   - delete local temp files, advance the local checkpoint and upload the `_checkpoint` mirror.
3. **Close the sink**: `sink.Close()` performs a final tail flush when `flush_on_shutdown: true`
   (idempotent when the checkpoint already covers everything) and cleans up. The process then exits
   cleanly (interrupted backfill also flushes already-completed rows and exits 0; completed partial
   progress is preserved at the last contiguous watermark).

Kubernetes must give the pod enough time to finish steps 2-3. The deployment manifests in `k8s/`
use `terminationGracePeriodSeconds: 300`; the shutdown flush timeout is 180s and the sink close
timeout is 120s. If the grace period is shorter than the flush duration, Kubernetes sends SIGKILL
mid-publish; the journal + local staging files (or checksum verification of already published final
objects) make the next start recover safely without duplicate publication or checkpoint
advancement past missing data.

Kafka sink shutdown still goes through the same `FlushCheckpoint` + `Close` path (Kafka checkpoint
row + maintenance loop final flush) and is unaffected by the Parquet stale-stage logic.

## 9. Operational Notes

- Keep the checkpoint and `<checkpoint>.journal` on the same persistent volume (docker compose uses
  `rpcstream-data`); a single checkpoint path should have only one writer process at a time.
- Only `_checkpoint/` is a remote control directory; exclude it from downstream Hive/Spark scans.
  Local staging files stay under the container checkpoint volume and are removed after commit.
- Range-based filenames are deterministic: replaying the same block range overwrites the same final
  objects (idempotent backfill). If a replay produces a different chunk split, downstream dedupes on
  `(block_number, id)`.
- Monitor logs: `storage.journal_recovered`, `storage.journal_discarded`,
  `storage.checkpoint_mirror_failed`, `storage.flush_failed`, `storage.size_flush_failed`.
- The Kafka sink is unchanged and still uses its own Kafka micro-batch / EOS path.

### Upload timeouts and graceful shutdown

- `RPCSTREAM_UPLOAD_TIMEOUT` (Go duration, default `1h`) bounds each storage
  flush/upload phase: periodic async flushes, retry flushes, `Sink.Close()`,
  realtime/backfill shutdown flushes, and Databricks HTTP requests.
  `UploadTimeout()` is shared by all these paths so a large batch (for example
  BSC 1GiB spool / ~2GB output on a 30Mbps uplink) is not aborted after 180s
  or 600s mid-upload.
- Docker containers should set `stop_grace_period` longer than this budget
  (the reference compose file uses `2h30m` for `rpcstream`; the BSC service in
  the VPS override uses the same) so SIGTERM does not turn into SIGKILL before
  the shutdown flush finishes.
- Retry after a failed upload still uses the staging/journal protocol; the
  timeout only bounds a single attempt and can be raised via env without
  changing code (for example `RPCSTREAM_UPLOAD_TIMEOUT=2h`).
