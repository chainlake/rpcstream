import type { ReactNode } from 'react'

interface KeyValueProps {
  label: string
  value: ReactNode
  hint?: string
  mono?: boolean
}

export function KeyValue({ label, value, hint, mono = false }: KeyValueProps) {
  return (
    <div className="min-w-0">
      <dt
        className="flex items-center gap-1 text-[11px] font-medium uppercase tracking-wider text-slate-500"
        title={hint}
      >
        {label}
        {hint ? (
          <span className="cursor-help text-[10px] text-slate-600" aria-label={hint}>
            ⓘ
          </span>
        ) : null}
      </dt>
      <dd className={`mt-1 break-words text-sm text-slate-200 ${mono ? 'font-mono' : ''}`}>
        {value}
      </dd>
    </div>
  )
}
