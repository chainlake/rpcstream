import { Badge } from './Badge'

interface BoolChipProps {
  label: string
  value: boolean | null | undefined
}

export function BoolChip({ label, value }: BoolChipProps) {
  if (value === null || value === undefined) {
    return (
      <Badge tone="slate">
        <span>{label}</span>
        <span className="font-mono normal-case text-slate-400">—</span>
      </Badge>
    )
  }
  return (
    <Badge tone={value ? 'green' : 'slate'} dot>
      <span>{label}</span>
      <span className="font-mono normal-case">{value ? 'Yes' : 'No'}</span>
    </Badge>
  )
}
