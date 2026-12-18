import { render, screen, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import type { LifecycleSnapshot, RuntimeState } from '../api/types'
import { Header } from '../components/layout/Header'
import { PerformanceOverview } from '../components/performance/PerformanceOverview'
import { PipelineConfig } from '../components/pipeline/PipelineConfig'
import { ProgressOverview } from '../components/progress/ProgressOverview'
import { RPCOverview } from '../components/rpc/RPCOverview'
import { RuntimeOverview } from '../components/runtime/RuntimeOverview'
import { EntityBufferTable } from '../components/storage/EntityBufferTable'
import { MicroBatchOverview } from '../components/storage/MicroBatchOverview'
import { runtimeStateMeta } from '../lib/status'
import { makeStatus, nonMicroBatchSink } from '../test/fixtures'

describe('RuntimeOverview lifecycle states', () => {
  const cases: Array<{ state: RuntimeState | 'unknown'; label: string }> = [
    { state: 'starting', label: 'Starting' },
    { state: 'running', label: 'Running' },
    { state: 'stopping', label: 'Stopping' },
    { state: 'stopped', label: 'Stopped' },
    { state: 'completed', label: 'Completed' },
    { state: 'error', label: 'Error' },
    { state: 'unknown', label: 'Unknown' },
  ]

  for (const { state, label } of cases) {
    it(`renders ${state}`, () => {
      const runtime: Omit<LifecycleSnapshot, 'state'> & { state: string } = {
        ...makeStatus().runtime,
        state,
        error: state === 'error' ? 'RAW_ERROR_SENTINEL' : null,
      }
      render(<RuntimeOverview runtime={runtime} />)
      expect(screen.getAllByText(label).length).toBeGreaterThan(0)
      if (state === 'error') {
        expect(screen.getByText(/Runtime error reported/)).toBeInTheDocument()
        expect(screen.queryByText(/RAW_ERROR_SENTINEL/)).not.toBeInTheDocument()
      }
    })
  }

  it('maps unknown runtime states safely', () => {
    expect(runtimeStateMeta('unknown')).toEqual({ label: 'Unknown', tone: 'slate' })
    expect(runtimeStateMeta('future-state')).toEqual({ label: 'future-state', tone: 'slate' })
  })
})

describe('Header separation of API and runtime state', () => {
  it('shows runtime unknown when no status is available', () => {
    render(
      <Header status={null} connection="connecting" stale={false} pollIntervalMs={1500} />,
    )
    expect(screen.getByText('Runtime Unknown')).toBeInTheDocument()
    expect(screen.getByText('API Connecting')).toBeInTheDocument()
    expect(screen.queryByText('Running')).not.toBeInTheDocument()
  })

  it('keeps API disconnected separate from last known runtime state and warns when stale', () => {
    render(
      <Header status={makeStatus()} connection="disconnected" stale pollIntervalMs={1500} />,
    )
    expect(screen.getByText('Running')).toBeInTheDocument()
    expect(screen.getByText('API Disconnected')).toBeInTheDocument()
    expect(screen.getByText('Stale data')).toBeInTheDocument()
    expect(screen.getByText(/Updated/)).toBeInTheDocument()
    expect(screen.getByText('Auto-refresh: 1.5s')).toBeInTheDocument()
  })
})

describe('ProgressOverview semantics and null handling', () => {
  it('never fabricates processed cursor or converts nulls to zero', () => {
    render(
      <ProgressOverview
        pipeline={makeStatus().pipeline}
        progress={{
          chain_head: null,
          commit_watermark: null,
          lag_blocks: null,
          failed_gaps: null,
          pending_completed_cursors: null,
          last_watermark_advance_at: null,
        }}
      />,
    )
    const processedCard = screen.getByTitle(
      'Highest successfully processed cursor is not available in /api/v1/status',
    )
    expect(within(processedCard).getByText('—')).toBeInTheDocument()
    expect(within(processedCard).getByText('Not exposed by current internal status API')).toBeInTheDocument()
    expect(screen.queryByText('0')).not.toBeInTheDocument()
    expect(screen.getAllByText('—').length).toBeGreaterThan(4)
  })

  it('renders available chain head, commit watermark and lag with distinct labels', () => {
    render(<ProgressOverview pipeline={makeStatus().pipeline} progress={makeStatus().progress} />)
    expect(screen.getByText('Chain Head')).toBeInTheDocument()
    expect(screen.getByText('Processed Cursor')).toBeInTheDocument()
    expect(screen.getByText('Commit Watermark')).toBeInTheDocument()
    expect(screen.getAllByText('21,500,000').length).toBeGreaterThan(0)
    expect(screen.getByText('21,499,990')).toBeInTheDocument()
    expect(screen.getByText('10')).toBeInTheDocument()
  })
})

describe('PerformanceOverview null rates', () => {
  it('shows unavailable states instead of zero and labels rolling window', () => {
    render(
      <PerformanceOverview
        performance={{
          processed_cursors: 0,
          failed_cursors: 0,
          processed_rows: 0,
          blocks_per_second: null,
          rows_per_second: null,
          runtime_started_at: null,
          last_successful_processing_at: null,
        }}
      />,
    )
    expect(screen.queryByText(/0 blocks\/s/)).not.toBeInTheDocument()
    expect(screen.queryByText(/0 rows\/s/)).not.toBeInTheDocument()
    expect(screen.getAllByText('Rolling 10-second window')).toHaveLength(2)
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(4)
  })
})

describe('MicroBatchOverview capability handling', () => {
  it('shows capability explanation instead of fake metrics for unsupported sinks', () => {
    const sink = makeStatus({ sink: nonMicroBatchSink }).sink
    render(<MicroBatchOverview sink={sink} />)
    expect(screen.getByText('Micro-batch metrics unavailable for this sink')).toBeInTheDocument()
    expect(screen.queryByText('Successful Flush Batches')).not.toBeInTheDocument()
    expect(screen.queryByText('Total Buffered Rows')).not.toBeInTheDocument()
  })

  it('renders micro-batch metrics and sanitized last flush error', () => {
    const status = makeStatus({
      sink: {
        flush: {
          ...makeStatus().sink.flush!,
          last_flush_error: 'sanitized flush error',
        },
      },
    })
    render(<MicroBatchOverview sink={status.sink} />)
    expect(screen.getByText('Estimated Buffered Bytes')).toBeInTheDocument()
    expect(screen.getByText('Estimated buffered payload size, not process RAM')).toBeInTheDocument()
    expect(screen.getByText('Successful Flush Batches')).toBeInTheDocument()
    expect(screen.getByText('842.5 ms')).toBeInTheDocument()
    expect(screen.getByText('sanitized flush error')).toBeInTheDocument()
  })
})

describe('EntityBufferTable', () => {
  it('sorts by buffered rows descending and formats values', () => {
    const buffer = makeStatus().sink.buffer!
    render(<EntityBufferTable buffer={buffer} />)
    const rows = screen.getAllByRole('row')
    expect(rows).toHaveLength(3)
    const firstDataRow = rows[1]!
    const secondDataRow = rows[2]!
    expect(within(firstDataRow).getByText('log')).toBeInTheDocument()
    expect(within(firstDataRow).getByText('4,680')).toBeInTheDocument()
    expect(within(firstDataRow).getByText('1.97 MB')).toBeInTheDocument()
    expect(within(secondDataRow).getByText('block')).toBeInTheDocument()
  })

  it('handles empty entity lists and null cursors', () => {
    const { rerender } = render(
      <EntityBufferTable
        buffer={{
          total_buffered_rows: 0,
          estimated_buffered_bytes: 0,
          entity_count: 0,
          entities: [],
        }}
      />,
    )
    expect(screen.getByText('No entities currently hold buffered rows.')).toBeInTheDocument()

    rerender(
      <EntityBufferTable
        buffer={{
          total_buffered_rows: 5,
          estimated_buffered_bytes: 100,
          entity_count: 1,
          entities: [
            {
              entity: 'block',
              buffered_rows: 5,
              estimated_bytes: 100,
              first_cursor: null,
              last_cursor: null,
            },
          ],
        }}
      />,
    )
    const row = screen.getAllByRole('row')[1]!
    expect(within(row).getAllByText('—')).toHaveLength(2)
  })
})

describe('RPCOverview and PipelineConfig null handling', () => {
  it('renders unavailable values for null RPC fields', () => {
    render(
      <RPCOverview
        rpc={{ current_limit: null, inflight: null, breaker_state: null, tripped: null }}
      />,
    )
    expect(screen.getByText('Current Concurrency Limit')).toBeInTheDocument()
    expect(screen.getAllByText('Unknown').length).toBeGreaterThanOrEqual(2)
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(2)
  })

  it('renders sanitized pipeline config with null and empty values', () => {
    render(
      <PipelineConfig
        pipeline={{
          ...makeStatus().pipeline,
          chain_id: null,
          entities: [],
        }}
      />,
    )
    expect(screen.getByText('Pipeline Name')).toBeInTheDocument()
    expect(screen.getByText('Configured Entities')).toBeInTheDocument()
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(2)
  })
})
