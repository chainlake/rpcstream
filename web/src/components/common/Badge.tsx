import type { ReactNode } from 'react'
import type { Tone } from '../../lib/status'

const toneClasses: Record<Tone, string> = {
  green: 'border-emerald-500/30 bg-emerald-500/10 text-emerald-300',
  blue: 'border-sky-500/30 bg-sky-500/10 text-sky-300',
  amber: 'border-amber-500/30 bg-amber-500/10 text-amber-300',
  slate: 'border-slate-700 bg-slate-800/60 text-slate-300',
  red: 'border-rose-500/30 bg-rose-500/10 text-rose-300',
  violet: 'border-violet-500/30 bg-violet-500/10 text-violet-300',
}

const dotClasses: Record<Tone, string> = {
  green: 'bg-emerald-400',
  blue: 'bg-sky-400',
  amber: 'bg-amber-400',
  slate: 'bg-slate-400',
  red: 'bg-rose-400',
  violet: 'bg-violet-400',
}

interface BadgeProps {
  tone: Tone
  children: ReactNode
  dot?: boolean
  className?: string
  title?: string
}

export function Badge({ tone, children, dot = false, className = '', title }: BadgeProps) {
  return (
    <span
      title={title}
      className={`inline-flex items-center gap-1.5 rounded border px-2 py-0.5 text-[11px] font-medium uppercase tracking-wider ${toneClasses[tone]} ${className}`}
    >
      {dot ? <span className={`h-1.5 w-1.5 rounded-full ${dotClasses[tone]}`} aria-hidden="true" /> : null}
      {children}
    </span>
  )
}
