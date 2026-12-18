import { useEffect, useRef, useState } from 'react'
import { fetchRuntimeStatus } from '../api/client'
import type { ConnectionState, StatusResponse } from '../api/types'
import {
  appendSample,
  createHistorySample,
  type HistorySample,
} from '../lib/history'
import {
  appendRuntimeEvents,
  deriveRuntimeEvents,
  type RuntimeEvent,
} from '../lib/runtimeEvents'

export const POLL_INTERVAL_MS = 1500

export interface RuntimeStatusState {
  status: StatusResponse | null
  connection: ConnectionState
  error: string | null
  lastSuccessAt: Date | null
  samples: HistorySample[]
  events: RuntimeEvent[]
}

const initialState: RuntimeStatusState = {
  status: null,
  connection: 'connecting',
  error: null,
  lastSuccessAt: null,
  samples: [],
  events: [],
}

function isAbortError(error: unknown): boolean {
  return (
    (error instanceof DOMException && error.name === 'AbortError') ||
    (error instanceof Error && error.name === 'AbortError')
  )
}

export function useRuntimeStatus(intervalMs: number = POLL_INTERVAL_MS): RuntimeStatusState {
  const [state, setState] = useState<RuntimeStatusState>(initialState)
  const previousStatusRef = useRef<StatusResponse | null>(null)
  const lastTimestampRef = useRef<string | null>(null)

  useEffect(() => {
    let cancelled = false
    let timer: ReturnType<typeof setTimeout> | null = null
    let controller: AbortController | null = null

    const scheduleNext = () => {
      if (cancelled) return
      timer = setTimeout(() => {
        void poll()
      }, intervalMs)
    }

    const poll = async () => {
      if (cancelled) return
      controller = new AbortController()
      try {
        const next = await fetchRuntimeStatus(controller.signal)
        if (cancelled) return

        let acceptedSample: HistorySample | null = null
        let newEvents: RuntimeEvent[] = []
        if (lastTimestampRef.current !== next.timestamp) {
          const sample = createHistorySample(next)
          if (sample) {
            lastTimestampRef.current = next.timestamp
            acceptedSample = sample
            newEvents = deriveRuntimeEvents(previousStatusRef.current, next)
            previousStatusRef.current = next
          }
        }

        setState((previous) => ({
          status: next,
          connection: 'connected',
          error: null,
          lastSuccessAt: new Date(),
          samples: acceptedSample
            ? appendSample(previous.samples, acceptedSample)
            : previous.samples,
          events:
            newEvents.length > 0
              ? appendRuntimeEvents(previous.events, newEvents)
              : previous.events,
        }))
      } catch (error) {
        if (cancelled) return
        if (isAbortError(error)) return
        const message = error instanceof Error ? error.message : 'Unknown API error'
        setState((previous) => ({
          ...previous,
          connection: 'disconnected',
          error: message,
        }))
      } finally {
        controller = null
        if (!cancelled) scheduleNext()
      }
    }

    void poll()

    return () => {
      cancelled = true
      if (timer !== null) clearTimeout(timer)
      controller?.abort()
    }
  }, [intervalMs])

  return state
}
