import { useIncidents } from '../hooks/useIncidents'
import { TrendLineChart } from '../components/charts/TrendLineChart'
import { TimeHeatmap } from '../components/charts/TimeHeatmap'
import { RecentIncidents } from '../components/feed/RecentIncidents'
import { Panel, SectionLabel } from '../components/layout/Panel'

export function Timeline({ campus }: { campus: string }) {
  const { loading, error, trend, heatmap, dayNames, timeBlocks, filtered } = useIncidents(campus, 60)

  if (loading) {
    return <p className="p-6 text-sm" style={{ color: 'var(--text-muted)' }}>Loading incident data…</p>
  }
  if (error) {
    return <p className="p-6 text-sm" style={{ color: 'var(--status-high)' }}>Couldn't load data: {error}</p>
  }

  const recentSorted = [...filtered]
    .sort((a, b) => new Date(b.occurred_at).getTime() - new Date(a.occurred_at).getTime())
    .slice(0, 20)

  return (
    <div className="p-6 flex flex-col gap-6">
      <Panel>
        <SectionLabel>Incidents, last 60 days</SectionLabel>
        <TrendLineChart data={trend} />
      </Panel>

      <Panel>
        <SectionLabel>When incidents happen</SectionLabel>
        <TimeHeatmap grid={heatmap} dayNames={dayNames} timeBlocks={timeBlocks} />
      </Panel>

      <Panel>
        <SectionLabel>Full log, most recent first</SectionLabel>
        <RecentIncidents incidents={recentSorted} />
      </Panel>
    </div>
  )
}
