import type { ReactNode } from 'react'

interface MetricCardProps {
  label: string
  value: ReactNode
  hint?: string
  sublabel?: string
  accent?: 'default' | 'green' | 'amber' | 'red' | 'blue'
  title?: string
}

const accentClasses: Record<NonNullable<MetricCardProps['accent']>, string> = {
  default: 'border-slate-800/80 bg-slate-900/40',
  green: 'border-emerald-500/25 bg-emerald-500/5',
  amber: 'border-amber-500/25 bg-amber-500/5',
  red: 'border-rose-500/25 bg-rose-500/5',
  blue: 'border-sky-500/25 bg-sky-500/5',
}

export function MetricCard({
  label,
  value,
  hint,
  sublabel,
  accent = 'default',
  title,
}: MetricCardProps) {
  return (
    <div
      title={title}
      className={`rounded-md border px-3 py-2.5 ${accentClasses[accent]}`}
    >
      <div className="flex items-center justify-between gap-2">
        <span className="text-[11px] font-medium uppercase tracking-wider text-slate-500">
          {label}
        </span>
        {hint ? (
          <span
            className="cursor-help text-[10px] text-slate-600"
            title={hint}
            aria-label={hint}
          >
            ⓘ
          </span>
        ) : null}
      </div>
      <div className="mt-1.5 font-mono text-lg leading-tight text-slate-100">{value}</div>
      {sublabel ? <div className="mt-1 text-[11px] text-slate-500">{sublabel}</div> : null}
    </div>
  )
}
