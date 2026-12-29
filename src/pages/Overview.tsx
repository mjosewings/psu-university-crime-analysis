import { useIncidents } from '../hooks/useIncidents'
import { KpiCard } from '../components/kpi/KpiCard'
import { TrendLineChart } from '../components/charts/TrendLineChart'
import { OffenseBarChart } from '../components/charts/OffenseBarChart'
import { CampusBarChart } from '../components/charts/CampusBarChart'
import { TimeHeatmap } from '../components/charts/TimeHeatmap'
import { RecentIncidents } from '../components/feed/RecentIncidents'
import { Panel, SectionLabel } from '../components/layout/Panel'
import { DataQualityMonitor } from '../components/quality/DataQualityMonitor'

export function Overview({ campus }: { campus: string }) {
  const { loading, error, trend, byOffense, byCampus, heatmap, recent, kpis, dayNames, timeBlocks } =
    useIncidents(campus, 30)

  if (loading) {
    return <p className="p-6 text-sm" style={{ color: 'var(--text-muted)' }}>Loading incident data…</p>
  }

  if (error) {
    return <p className="p-6 text-sm" style={{ color: 'var(--status-high)' }}>Couldn't load data: {error}</p>
  }

  const deltaUp = kpis.delta >= 0

  return (
    <div className="p-6 flex flex-col gap-6">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
        <KpiCard label="Total incidents (30d)" value={kpis.total} />
        <KpiCard label="Avg per day" value={kpis.avgPerDay.toFixed(1)} />
        <KpiCard label="Most common" value={kpis.topOffense} />
        <KpiCard
          label="15-day trend"
          value={`${deltaUp ? '+' : ''}${kpis.delta}`}
          tone={deltaUp ? 'up' : 'down'}
          hint={deltaUp ? 'more than prior period' : 'fewer than prior period'}
        />
      </div>

      <DataQualityMonitor />

      <div className="grid md:grid-cols-[1.6fr_1fr] gap-6">
        <div className="flex flex-col gap-6">
          <Panel>
            <SectionLabel>Incidents, last 30 days</SectionLabel>
            <TrendLineChart data={trend} />
          </Panel>

          <Panel>
            <SectionLabel>Top offense types</SectionLabel>
            <OffenseBarChart data={byOffense} />
          </Panel>

          <Panel>
            <SectionLabel>When incidents happen</SectionLabel>
            <TimeHeatmap grid={heatmap} dayNames={dayNames} timeBlocks={timeBlocks} />
          </Panel>
        </div>

        <div className="flex flex-col gap-6">
          <Panel>
            <SectionLabel>Incidents by campus</SectionLabel>
            <CampusBarChart data={byCampus} />
          </Panel>

          <Panel>
            <SectionLabel>Recent incidents</SectionLabel>
            <RecentIncidents incidents={recent} />
          </Panel>
        </div>
      </div>

      <p className="text-xs pt-2" style={{ color: 'var(--text-muted)' }}>
        Independent student project. Not affiliated with or endorsed by Penn State University or University
        Police &amp; Public Safety. Data sourced from the publicly posted daily crime log.
      </p>
    </div>
  )
}
