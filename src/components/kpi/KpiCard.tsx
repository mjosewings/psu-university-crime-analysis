import type { ReactNode } from 'react'

interface KpiCardProps {
  label: string
  value: ReactNode
  hint?: string
  tone?: 'neutral' | 'up' | 'down'
}

const TONE_COLOR: Record<string, string> = {
  neutral: 'var(--text-primary)',
  up: 'var(--status-high)',
  down: 'var(--status-low)',
}

export function KpiCard({ label, value, hint, tone = 'neutral' }: KpiCardProps) {
  return (
    <div
      className="rounded-card border px-4 py-4"
      style={{ borderColor: 'var(--border-hairline)', background: 'var(--surface-card)' }}
    >
      <p className="text-xs" style={{ color: 'var(--text-secondary)' }}>
        {label}
      </p>
      <p
        className="font-display text-3xl mt-1.5 leading-none"
        style={{ color: TONE_COLOR[tone] }}
      >
        {value}
      </p>
      {hint && (
        <p className="text-xs mt-1.5" style={{ color: 'var(--text-muted)' }}>
          {hint}
        </p>
      )}
    </div>
  )
}
