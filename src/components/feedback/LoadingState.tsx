export function LoadingState({ label }: { label: string }) {
  return (
    <div className="space-y-3 py-4" role="status" aria-label={label}>
      <span className="sr-only">{label}</span>
      <div aria-hidden="true" className="h-3 w-2/5 rounded animate-pulse motion-reduce:animate-none" style={{ background: 'var(--surface-sunken)' }} />
      <div aria-hidden="true" className="h-8 w-full rounded animate-pulse motion-reduce:animate-none" style={{ background: 'var(--surface-sunken)' }} />
      <div aria-hidden="true" className="h-3 w-4/5 rounded animate-pulse motion-reduce:animate-none" style={{ background: 'var(--surface-sunken)' }} />
    </div>
  )
}