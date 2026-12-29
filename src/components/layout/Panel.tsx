import type { ReactNode } from 'react'

export function SectionLabel({ children }: { children: ReactNode }) {
  return (
    <p className="text-xs mb-2" style={{ color: 'var(--text-secondary)' }}>
      {children}
    </p>
  )
}

export function Panel({ children }: { children: ReactNode }) {
  return (
    <div
      className="rounded-card border p-4"
      style={{ borderColor: 'var(--border-hairline)', background: 'var(--surface-card)' }}
    >
      {children}
    </div>
  )
}
