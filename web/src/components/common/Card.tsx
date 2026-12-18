import type { ReactNode } from 'react'
import type { LucideIcon } from 'lucide-react'

interface CardProps {
  title: string
  subtitle?: string
  icon?: LucideIcon
  iconClassName?: string
  headerRight?: ReactNode
  children: ReactNode
  className?: string
  contentClassName?: string
}

export function Card({
  title,
  subtitle,
  icon: Icon,
  iconClassName = 'text-slate-400',
  headerRight,
  children,
  className = '',
  contentClassName = '',
}: CardProps) {
  return (
    <section
      className={`flex flex-col rounded-xl border border-slate-800/70 bg-[#0b111b] ${className}`}
    >
      <header className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800/60 px-4 py-2.5 sm:px-5">
        <div className="min-w-0">
          <div className="flex items-center gap-2">
            {Icon ? <Icon className={`h-4 w-4 shrink-0 ${iconClassName}`} aria-hidden="true" /> : null}
            <h2 className="text-sm font-semibold tracking-tight text-slate-100">{title}</h2>
          </div>
          {subtitle ? <p className="mt-1 text-xs text-slate-500">{subtitle}</p> : null}
        </div>
        {headerRight ? <div className="flex shrink-0 items-center gap-2">{headerRight}</div> : null}
      </header>
      <div className={`flex flex-1 flex-col p-3 sm:p-4 ${contentClassName}`}>{children}</div>
    </section>
  )
}
