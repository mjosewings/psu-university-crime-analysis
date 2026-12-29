import { useMemo } from 'react'
import { useIncidents } from '../hooks/useIncidents'
import { CampusBarChart } from '../components/charts/CampusBarChart'
import { Panel, SectionLabel } from '../components/layout/Panel'

export function Campuses() {
  const { loading, error, filtered, byCampus } = useIncidents('All campuses', 30)

  const topOffenseByCampus = useMemo(() => {
    const counts = new Map<string, Map<string, number>>()
    filtered.forEach((i) => {
      if (!counts.has(i.campus)) counts.set(i.campus, new Map())
      const m = counts.get(i.campus)!
      m.set(i.offense, (m.get(i.offense) ?? 0) + 1)
    })
    const result: Record<string, string> = {}
    counts.forEach((offenseCounts, campus) => {
      let top = '—'
      let topCount = 0
      offenseCounts.forEach((count, offense) => {
        if (count > topCount) {
          top = offense
          topCount = count
        }
      })
      result[campus] = top
    })
    return result
  }, [filtered])

  if (loading) {
    return <p className="p-6 text-sm" style={{ color: 'var(--text-muted)' }}>Loading incident data…</p>
  }
  if (error) {
    return <p className="p-6 text-sm" style={{ color: 'var(--status-high)' }}>Couldn't load data: {error}</p>
  }

  return (
    <div className="p-6 flex flex-col gap-6">
      <Panel>
        <SectionLabel>Incidents by campus, last 30 days</SectionLabel>
        <CampusBarChart data={byCampus} />
      </Panel>

      <div className="grid grid-cols-2 md:grid-cols-3 gap-3">
        {byCampus.map((c) => (
          <Panel key={c.name}>
            <p className="text-sm" style={{ color: 'var(--text-primary)' }}>{c.name}</p>
            <p className="font-display text-2xl mt-1" style={{ color: 'var(--text-primary)' }}>{c.count}</p>
            <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>
              Most common: {topOffenseByCampus[c.name] ?? '—'}
            </p>
          </Panel>
        ))}
      </div>
    </div>
  )
}
