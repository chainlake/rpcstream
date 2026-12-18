# Docker S3 E2E Tests (Parquet Micro-Batch)

`test/e2e` contains Docker-backed integration tests that exercise the real S3
API path of the Parquet micro-batch sink against an isolated SeaweedFS
container. The tests verify temporary-object staging, atomic final commit,
journal-based crash recovery, checkpoint ordering, reorg replacement, duplicate
submission/replay idempotency, and CLI-level backfill/shutdown flush.

## Prerequisites

- Docker daemon available (`docker info`)
- Local `seaweedfs-local:latest` image, or network access to download the
  SeaweedFS release when building `docker/seaweed` for the first time
- Go toolchain (repository root)

## Run

```bash
# From repository root; builds the SeaweedFS image only if it is missing.
./test/e2e/run.sh

# Forward extra go test flags (example: only storage-level tests)
./test/e2e/run.sh -run TestE2ES3MicroBatchCommitAndRecovery
```

Equivalent manual command:

```bash
export RPCSTREAM_E2E_DOCKER=1
go test ./test/e2e -count=1 -v -timeout 10m
```

Without `RPCSTREAM_E2E_DOCKER=1`, the Docker tests are skipped, so plain
`go test ./...` works without Docker.

## What is covered

| Test | Scenario |
| --- | --- |
| `TestE2ES3MicroBatchCommitAndRecovery/micro_batch_commit_checkpoint_and_mirror` | One micro-batch commits a Parquet object, advances local + remote mirror checkpoint, removes journal, leaves no `_staging/` objects. |
| `.../crash_recovery_promotes_staged_and_overwrites_stale_final` | Crash state (journal + staged temp + stale final object from an old reorg) recovers by promoting staged object over stale final and advancing checkpoint. |
| `.../checkpoint_failure_keeps_journal_and_recovers_without_reupload` | Object commit succeeds but checkpoint write fails; journal survives, checkpoint does not advance; restart only finishes checkpoint without re-upload. |
| `.../reorg_replacement_overwrites_same_range_object` | Replaying a replaced block overwrites the same range object (`part-<first>-<last>.parquet`) with the new hash (Snappy Parquet). |
| `.../upload_failure_does_not_advance_checkpoint_and_recovers` | Final publish failure does not advance checkpoint; journal survives; restart promotes staged object and completes checkpoint. |
| `.../restart_duplicate_block_replay_overwrites_same_key` | Restart replay of the same block range overwrites the same range object (1 row, Snappy). |
| `TestE2ECLIDockerS3MicroBatchAndShutdownFlush/backfill_commits_one_micro_batch_and_checkpoint` | Real `rpcstream run-backfill` with 300s/128MB/512MB flush config emits exactly one Parquet+Snappy micro-batch file (`part-0000000100-0000000102.parquet`, 3 rows), checkpoint cursor=102, mirror consistent. |
| `TestE2ECLIDockerS3MicroBatchAndShutdownFlush/realtime_shutdown_flushes_before_interval` | Real `rpcstream run` with 300s interval writes nothing before shutdown; SIGTERM triggers `flush_on_shutdown` and commits a Snappy batch file + checkpoint. |
| `TestE2ECLIDockerS3MicroBatchAndShutdownFlush/backfill_sigterm_flushes_completed_batch_and_exits` | Real `rpcstream run-backfill` gets SIGTERM while processing the next block; it stops accepting new cursors, flushes the already-completed block to S3 + checkpoint, removes local staging/journal, and exits cleanly. |

Unit-level failure tests covering the same protocol (without Docker) live in
`internal/storage/microbatch_test.go`, `internal/storage/databricks_microbatch_test.go`,
and `internal/config/flush_test.go`.

Design and protocol details: [../../docs/parquet_microbatch.md](../../docs/parquet_microbatch.md).
