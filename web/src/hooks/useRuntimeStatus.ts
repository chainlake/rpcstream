import { useEffect, useState } from 'react'
import { fetchRuntimeStatus } from '../api/client'
import type { ConnectionState, StatusResponse } from '../api/types'

export const POLL_INTERVAL_MS = 1500

export interface RuntimeStatusState {
  status: StatusResponse | null
  connection: ConnectionState
  error: string | null
  lastSuccessAt: Date | null
}

const initialState: RuntimeStatusState = {
  status: null,
  connection: 'connecting',
  error: null,
  lastSuccessAt: null,
}

function isAbortError(error: unknown): boolean {
  return (
    (error instanceof DOMException && error.name === 'AbortError') ||
    (error instanceof Error && error.name === 'AbortError')
  )
}

export function useRuntimeStatus(intervalMs: number = POLL_INTERVAL_MS): RuntimeStatusState {
  const [state, setState] = useState<RuntimeStatusState>(initialState)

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
        setState({
          status: next,
          connection: 'connected',
          error: null,
          lastSuccessAt: new Date(),
        })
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
