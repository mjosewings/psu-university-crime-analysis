import { useIncidents } from '../hooks/useIncidents'
import { OffenseBarChart } from '../components/charts/OffenseBarChart'
import { Panel, SectionLabel } from '../components/layout/Panel'

export function OffenseTypes({ campus }: { campus: string }) {
  const { loading, error, byOffense, filtered } = useIncidents(campus, 30)
  const total = filtered.length || 1

  if (loading) {
    return <p className="p-6 text-sm" style={{ color: 'var(--text-muted)' }}>Loading incident data…</p>
  }
  if (error) {
    return <p className="p-6 text-sm" style={{ color: 'var(--status-high)' }}>Couldn't load data: {error}</p>
  }

  return (
    <div className="p-6 flex flex-col gap-6">
      <Panel>
        <SectionLabel>Offense types, last 30 days</SectionLabel>
        <OffenseBarChart data={byOffense} />
      </Panel>

      <Panel>
        <SectionLabel>Share of total incidents</SectionLabel>
        <div className="flex flex-col gap-3">
          {byOffense.map((o) => (
            <div key={o.offense} className="flex items-center gap-3 text-sm">
              <span className="w-36 shrink-0 truncate" style={{ color: 'var(--text-primary)' }}>
                {o.offense}
              </span>
              <div className="flex-1 h-2 rounded-full" style={{ background: 'var(--surface-sunken)' }}>
                <div
                  className="h-2 rounded-full"
                  style={{ width: `${Math.round((o.count / total) * 100)}%`, background: 'var(--chart-accent)' }}
                />
              </div>
              <span className="w-10 shrink-0 text-right font-mono text-xs" style={{ color: 'var(--text-muted)' }}>
                {Math.round((o.count / total) * 100)}%
              </span>
            </div>
          ))}
        </div>
      </Panel>
    </div>
  )
}
