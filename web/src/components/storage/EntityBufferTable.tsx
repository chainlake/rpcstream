import { Table2 } from 'lucide-react'
import type { BufferSnapshot } from '../../api/types'
import { formatBytes, formatCursor, formatInteger } from '../../lib/format'
import { Badge } from '../common/Badge'
import { Card } from '../common/Card'

interface EntityBufferTableProps {
  buffer: BufferSnapshot | null
  embedded?: boolean
}

export function EntityBufferTable({ buffer, embedded = false }: EntityBufferTableProps) {
  if (!buffer) {
    const unavailable = (
      <div className="rounded-md border border-slate-800 bg-slate-900/30 px-3 py-4 text-sm text-slate-500">
        Per-entity buffer snapshot is not available.
      </div>
    )
    return embedded ? <div className="p-4">{unavailable}</div> : <Card title="Per-Entity Buffers" icon={Table2}>{unavailable}</Card>
  }

  const rows = [...buffer.entities].sort((a, b) => {
    if (b.buffered_rows !== a.buffered_rows) return b.buffered_rows - a.buffered_rows
    return a.entity.localeCompare(b.entity)
  })

  const content = (
    <>
      {rows.length === 0 ? (
        <div className="px-4 py-8 text-center text-sm text-slate-500">
          No entities currently hold buffered rows.
        </div>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full min-w-[680px] border-collapse text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-left text-[11px] font-medium uppercase tracking-wider text-slate-500">
                <th scope="col" className="px-4 py-2.5 font-medium sm:px-5">
                  Entity
                </th>
                <th scope="col" className="px-4 py-2.5 text-right font-medium">
                  Buffered Rows
                </th>
                <th scope="col" className="px-4 py-2.5 text-right font-medium">
                  Estimated Bytes
                </th>
                <th scope="col" className="px-4 py-2.5 text-right font-medium">
                  First Cursor
                </th>
                <th scope="col" className="px-4 py-2.5 text-right font-medium">
                  Last Cursor
                </th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr
                  key={row.entity}
                  className="border-b border-slate-800/60 last:border-b-0 hover:bg-slate-900/40"
                >
                  <td className="px-4 py-2.5 font-mono text-xs text-slate-200 sm:px-5">
                    {row.entity}
                  </td>
                  <td className="px-4 py-2.5 text-right font-mono text-slate-200">
                    {formatInteger(row.buffered_rows)}
                  </td>
                  <td className="px-4 py-2.5 text-right font-mono text-slate-300">
                    {formatBytes(row.estimated_bytes)}
                  </td>
                  <td className="px-4 py-2.5 text-right font-mono text-slate-300">
                    {formatCursor(row.first_cursor)}
                  </td>
                  <td className="px-4 py-2.5 text-right font-mono text-slate-300">
                    {formatCursor(row.last_cursor)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="border-t border-slate-800/70 px-4 py-2.5 text-[11px] text-slate-500 sm:px-5">
        Sorted by buffered rows descending. Estimated Bytes is a payload-size heuristic, not actual
        process memory usage.
      </p>
    </>
  )

  if (embedded) return <div>{content}</div>

  return (
    <Card
      title="Per-Entity Buffers"
      subtitle="Internal engineering view of rows currently buffered in memory per entity"
      icon={Table2}
      headerRight={
        <Badge tone="slate">
          {formatInteger(buffer.entity_count)} entities · {formatInteger(buffer.total_buffered_rows)} rows
        </Badge>
      }
      contentClassName="p-0 sm:p-0"
    >
      {content}
    </Card>
  )
}
