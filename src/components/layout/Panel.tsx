import type { ReactNode } from 'react'

export function SectionLabel({ children }: { children: ReactNode }) {
  return (
    <h2 className="mb-3 text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>
      {children}
    </h2>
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
