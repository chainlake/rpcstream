import type { ReactNode } from 'react'
import type { LucideIcon } from 'lucide-react'

interface CardProps {
  title: string
  subtitle?: string
  icon?: LucideIcon
  headerRight?: ReactNode
  children: ReactNode
  className?: string
  contentClassName?: string
}

export function Card({
  title,
  subtitle,
  icon: Icon,
  headerRight,
  children,
  className = '',
  contentClassName = '',
}: CardProps) {
  return (
    <section
      className={`flex flex-col rounded-lg border border-slate-800/80 bg-[#0c121c] ${className}`}
    >
      <header className="flex flex-wrap items-start justify-between gap-3 border-b border-slate-800/80 px-4 py-3 sm:px-5">
        <div className="min-w-0">
          <div className="flex items-center gap-2">
            {Icon ? <Icon className="h-4 w-4 shrink-0 text-slate-400" aria-hidden="true" /> : null}
            <h2 className="text-sm font-semibold tracking-tight text-slate-100">{title}</h2>
          </div>
          {subtitle ? <p className="mt-1 text-xs text-slate-500">{subtitle}</p> : null}
        </div>
        {headerRight ? <div className="flex shrink-0 items-center gap-2">{headerRight}</div> : null}
      </header>
      <div className={`p-4 sm:p-5 ${contentClassName}`}>{children}</div>
    </section>
  )
}
