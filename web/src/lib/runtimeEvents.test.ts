import { describe, expect, it } from 'vitest'
import { makeStatus } from '../test/fixtures'
import {
  MAX_RUNTIME_EVENTS,
  appendRuntimeEvents,
  deriveRuntimeEvents,
  sortRuntimeEvents,
  type RuntimeEvent,
} from './runtimeEvents'
import { deriveCheckpointHealth, deriveFlushHealth, deriveRPCHealth } from './status'

const t0 = '2026-12-18T17:40:00.000Z'
const t1 = '2026-12-18T17:40:12.000Z'

describe('runtime event derivation', () => {
  it('creates no events on initial snapshot or HTTP-only unchanged snapshots', () => {
    const initial = makeStatus({ timestamp: t0 })
    expect(deriveRuntimeEvents(null, initial)).toEqual([])
    const sameValues = makeStatus({ timestamp: t1 })
    expect(deriveRuntimeEvents(initial, sameValues)).toEqual([])
  })

  it('creates exactly one green commit watermark event with actual timestamp and elapsed time', () => {
    const previous = makeStatus({
      timestamp: t0,
      progress: {
        commit_watermark: 100,
        last_watermark_advance_at: '2026-12-18T17:39:50.000Z',
      },
    })
    const next = makeStatus({
      timestamp: t1,
      progress: {
        commit_watermark: 101,
        last_watermark_advance_at: '2026-12-18T17:40:02.100Z',
      },
    })
    const events = deriveRuntimeEvents(previous, next)
    expect(events).toHaveLength(1)
    expect(events[0]).toMatchObject({
      kind: 'commit_watermark_advanced',
      previousWatermark: 100,
      newWatermark: 101,
      watermarkDelta: 1,
      elapsedSincePreviousMs: 12100,
      timestamp: '2026-12-18T17:40:02.100Z',
      aggregated: false,
    })
    // Repeated identical snapshot must not duplicate the event.
    const repeated = makeStatus({ timestamp: t1, progress: next.progress })
    expect(deriveRuntimeEvents(next, repeated)).toEqual([])
  })

  it('uses snapshot time only when backend timestamp is unavailable and omits unavailable elapsed', () => {
    const previous = makeStatus({
      timestamp: t0,
      progress: { commit_watermark: 100, last_watermark_advance_at: null },
    })
    const next = makeStatus({
      timestamp: t1,
      progress: { commit_watermark: 101, last_watermark_advance_at: null },
    })
    const events = deriveRuntimeEvents(previous, next)
    expect(events).toHaveLength(1)
    expect(events[0]?.timestamp).toBe(t1)
    expect(events[0]?.timestampMs).toBe(Date.parse(t1))
    expect(events[0]?.elapsedSincePreviousMs).toBeNull()
  })

  it('aggregates watermark jumps without fabricating intermediate events', () => {
    const previous = makeStatus({
      timestamp: t0,
      progress: {
        commit_watermark: 100,
        last_watermark_advance_at: '2026-12-18T17:39:00.000Z',
      },
    })
    const next = makeStatus({
      timestamp: t1,
      progress: {
        commit_watermark: 105,
        last_watermark_advance_at: '2026-12-18T17:40:11.000Z',
      },
    })
    const events = deriveRuntimeEvents(previous, next)
    expect(events).toHaveLength(1)
    expect(events[0]).toMatchObject({
      kind: 'commit_watermark_advanced',
      previousWatermark: 100,
      newWatermark: 105,
      watermarkDelta: 5,
      aggregated: true,
    })
  })

  it('creates blue flush success events with delta rows/files/duration', () => {
    const previous = makeStatus({ timestamp: t0 })
    const next = makeStatus({
      timestamp: t1,
      sink: {
        flush: {
          ...makeStatus().sink.flush!,
          successful_flush_batches: 5,
          rows_flushed: 45200,
          parquet_files_published: 10,
          last_successful_flush_at: '2026-12-18T17:40:11.500Z',
          last_flush_duration_ms: 2300,
        },
      },
    })
    const events = deriveRuntimeEvents(previous, next)
    const flush = events.find((event) => event.kind === 'parquet_flush_succeeded')
    expect(flush).toMatchObject({
      batches: 1,
      rowsFlushed: 200,
      filesCreated: 2,
      durationMs: 2300,
      timestamp: '2026-12-18T17:40:11.500Z',
      aggregated: false,
    })
  })

  it('aggregates multiple flush increments into one event without fake timestamps', () => {
    const previous = makeStatus({ timestamp: t0 })
    const next = makeStatus({
      timestamp: t1,
      sink: {
        flush: {
          ...makeStatus().sink.flush!,
          successful_flush_batches: 7,
          rows_flushed: 45300,
          parquet_files_published: 12,
          last_successful_flush_at: '2026-12-18T17:40:11.000Z',
        },
      },
    })
    const events = deriveRuntimeEvents(previous, next)
    const flushes = events.filter((event) => event.kind === 'parquet_flush_succeeded')
    expect(flushes).toHaveLength(1)
    expect(flushes[0]).toMatchObject({
      batches: 3,
      rowsFlushed: 300,
      filesCreated: 4,
      aggregated: true,
    })
  })

  it('creates red flush failure events only from failed counter increases', () => {
    const previous = makeStatus({ timestamp: t0 })
    // Buffered row change alone is not a flush event.
    const bufferChanged = makeStatus({
      timestamp: t1,
      sink: {
        buffer: { ...makeStatus().sink.buffer!, total_buffered_rows: 9999 },
      },
    })
    expect(
      deriveRuntimeEvents(previous, bufferChanged).filter((e) => e.kind.startsWith('parquet_flush')),
    ).toEqual([])

    const failed = makeStatus({
      timestamp: t1,
      sink: {
        state: 'flush_failed',
        flush: {
          ...makeStatus().sink.flush!,
          failed_flush_batches: 2,
          last_flush_error: 'sanitized disk full error',
        },
      },
    })
    const events = deriveRuntimeEvents(previous, failed)
    const failure = events.find((event) => event.kind === 'parquet_flush_failed')
    expect(failure).toMatchObject({
      batches: 2,
      errorMessage: 'sanitized disk full error',
      timestamp: t1,
      aggregated: true,
    })
    expect(failure?.rowsFlushed).toBeUndefined()
  })

  it('orders events by actual timestamps and bounds event history', () => {
    const previous = makeStatus({
      timestamp: t0,
      progress: {
        commit_watermark: 100,
        last_watermark_advance_at: '2026-12-18T17:39:58.000Z',
      },
    })
    const next = makeStatus({
      timestamp: t1,
      progress: {
        commit_watermark: 101,
        last_watermark_advance_at: '2026-12-18T17:40:02.100Z',
      },
      sink: {
        flush: {
          ...makeStatus().sink.flush!,
          successful_flush_batches: 5,
          last_successful_flush_at: '2026-12-18T17:40:10.000Z',
        },
      },
    })
    const events = deriveRuntimeEvents(previous, next)
    expect(events.map((e) => e.kind)).toEqual([
      'commit_watermark_advanced',
      'parquet_flush_succeeded',
    ])
    expect(events[0]!.timestampMs).toBeLessThan(events[1]!.timestampMs)

    let history: RuntimeEvent[] = []
    for (let i = 0; i < MAX_RUNTIME_EVENTS + 20; i += 1) {
      const prev = makeStatus({
        timestamp: new Date(Date.parse(t0) + i * 1000).toISOString(),
        progress: { commit_watermark: i },
      })
      const curr = makeStatus({
        timestamp: new Date(Date.parse(t0) + (i + 1) * 1000).toISOString(),
        progress: { commit_watermark: i + 1 },
      })
      history = appendRuntimeEvents(history, deriveRuntimeEvents(prev, curr))
    }
    expect(history).toHaveLength(MAX_RUNTIME_EVENTS)
    for (let i = 1; i < history.length; i += 1) {
      expect(history[i]!.timestampMs).toBeGreaterThanOrEqual(history[i - 1]!.timestampMs)
    }
    expect(sortRuntimeEvents([...history].reverse())[0]?.timestampMs).toBe(
      history[0]?.timestampMs,
    )
  })
})

describe('health summary derivations', () => {
  it('derives flush health states honestly from backend state and counters', () => {
    const base = makeStatus()
    expect(deriveFlushHealth(base.sink)).toBe('healthy')

    const failed = makeStatus({ sink: { state: 'flush_failed' } })
    expect(deriveFlushHealth(failed.sink)).toBe('failed')

    const onlyFailures = makeStatus({
      sink: {
        flush: {
          ...makeStatus().sink.flush!,
          successful_flush_batches: 0,
          failed_flush_batches: 1,
        },
      },
    })
    expect(deriveFlushHealth(onlyFailures.sink)).toBe('failed')

    const recoveredWarning = makeStatus({
      sink: { flush: { ...makeStatus().sink.flush!, failed_flush_batches: 1 } },
    })
    expect(deriveFlushHealth(recoveredWarning.sink)).toBe('warning')

    const noFlushYet = makeStatus({
      sink: {
        state: 'buffering',
        flush: {
          ...makeStatus().sink.flush!,
          successful_flush_batches: 0,
          failed_flush_batches: 0,
        },
      },
    })
    expect(deriveFlushHealth(noFlushYet.sink)).toBe('unknown')

    const unsupported = makeStatus({
      sink: {
        supported: false,
        capability: 'none',
        state: null,
        buffer: null,
        policy: null,
        flush: null,
      },
    })
    expect(deriveFlushHealth(unsupported.sink)).toBe('unknown')
  })

  it('derives RPC and checkpoint health states', () => {
    expect(deriveRPCHealth(makeStatus().rpc)).toBe('healthy')
    expect(deriveRPCHealth({ ...makeStatus().rpc, breaker_state: 'half_open' })).toBe('warning')
    expect(deriveRPCHealth({ ...makeStatus().rpc, breaker_state: 'open' })).toBe('failed')
    expect(deriveRPCHealth({ ...makeStatus().rpc, tripped: true })).toBe('failed')
    expect(
      deriveRPCHealth({ current_limit: null, inflight: null, breaker_state: null, tripped: null }),
    ).toBe('unknown')

    const status = makeStatus()
    expect(deriveCheckpointHealth(status, 'healthy')).toBe('healthy')
    expect(deriveCheckpointHealth(status, 'warning')).toBe('warning')
    expect(deriveCheckpointHealth(status, 'error')).toBe('failed')
    expect(deriveCheckpointHealth(makeStatus({ progress: { commit_watermark: null } }), 'healthy')).toBe(
      'unknown',
    )
  })
})
