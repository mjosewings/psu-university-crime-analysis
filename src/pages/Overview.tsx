import { useMemo } from 'react'
import { useCampuses } from '../hooks/useCampuses'
import { useIncidentList } from '../hooks/useIncidentList'
import { useOverview } from '../hooks/useOverview'
import { useOffenseAnalytics, useTrendAnalytics } from '../hooks/useAnalytics'
import { KpiCard } from '../components/kpi/KpiCard'
import { TrendLineChart } from '../components/charts/TrendLineChart'
import { OffenseBarChart } from '../components/charts/OffenseBarChart'
import { CampusBarChart } from '../components/charts/CampusBarChart'
import { RecentIncidents } from '../components/feed/RecentIncidents'
import { Panel, SectionLabel } from '../components/layout/Panel'
import { DataQualityMonitor } from '../components/quality/DataQualityMonitor'
import { LoadingState } from '../components/feedback/LoadingState'

function dateString(date: Date) {
  return date.toISOString().slice(0, 10)
}

function StateMessage({ message, onRetry }: { message: string; onRetry?: () => void }) {
  return (
    <div className="py-5 text-center">
      <p className="text-sm" style={{ color: 'var(--text-muted)' }}>{message}</p>
      {onRetry && (
        <button
          type="button"
          onClick={onRetry}
          className="mt-2 text-sm underline"
          style={{ color: 'var(--text-secondary)' }}
        >
          Retry
        </button>
      )}
    </div>
  )
}

export function Overview({ campus }: { campus: string }) {
  const overview = useOverview()
  const campuses = useCampuses()

  const endDate = dateString(new Date())
  const start = new Date()
  start.setUTCDate(start.getUTCDate() - 29)
  const startDate = dateString(start)

  const campusId = campus === 'All campuses'
    ? undefined
    : campuses.data?.data.find((item) => item.campus_name === campus)?.campus_id
  const campusLoading = campus !== 'All campuses' && campuses.data === null && campuses.error === null
  const campusMissing = campus !== 'All campuses' && campuses.data !== null && campusId === undefined
  const campusUnavailable = campus !== 'All campuses' && (campuses.error !== null || campusMissing)
  const analyticsParams = {
    campus_id: campusId,
    start_date: startDate,
    end_date: endDate,
  }

  const trend = useTrendAnalytics({ ...analyticsParams, interval: 'day' })
  const offenses = useOffenseAnalytics(analyticsParams)
  const recent = useIncidentList({
    campus_id: campusId,
    start_date: startDate,
    end_date: endDate,
    limit: 6,
    offset: 0,
  })

  const delta = useMemo(() => {
    if (!trend.data) return 0
    const midpoint = new Date(startDate)
    midpoint.setUTCDate(midpoint.getUTCDate() + 15)
    const midpointDate = dateString(midpoint)
    const firstHalf = trend.data
      .filter((point) => point.period < midpointDate)
      .reduce((total, point) => total + point.incident_count, 0)
    const secondHalf = trend.data
      .filter((point) => point.period >= midpointDate)
      .reduce((total, point) => total + point.incident_count, 0)
    return secondHalf - firstHalf
  }, [trend.data, startDate])

  const trendData = trend.data?.map((point) => ({ date: point.period, count: point.incident_count })) ?? []
  const offenseData = offenses.data?.map((offense) => ({
    offense: offense.offense_description || offense.offense_code,
    count: offense.incident_count,
  })) ?? []
  const campusData = overview.data?.campus_breakdown.slice(0, 8).map((item) => ({
    name: item.campus_name,
    count: item.incident_count,
  })) ?? []

  return (
    <div className="p-4 flex flex-col gap-6 sm:p-6">
      {campuses.error && campus !== 'All campuses' && (
        <StateMessage message={`Couldn't load campus filters: ${campuses.error.message}`} onRetry={campuses.refresh} />
      )}
      {campusMissing && (
        <p className="text-sm" role="status" style={{ color: 'var(--status-high)' }}>
          The selected campus is not available from the campus API. Campus-filtered panels cannot be shown.
        </p>
      )}

      {overview.loading ? (
        <LoadingState label="Loading overview totals" />
      ) : overview.error ? (
        <StateMessage message={`Couldn't load overview totals: ${overview.error.message}`} onRetry={overview.refresh} />
      ) : overview.data ? (
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
          <KpiCard label="Total incidents · all campuses" value={overview.data.total_incidents} />
          <KpiCard label="Reported in last 30 days · all campuses" value={overview.data.incidents_last_30_days} />
          <KpiCard label="Active campuses" value={overview.data.active_campuses} />
          <KpiCard
            label="15-day change · current campus filter"
            value={trend.loading ? '…' : trend.error || campusUnavailable ? '—' : `${delta >= 0 ? '+' : ''}${delta}`}
            tone={delta >= 0 ? 'up' : 'down'}
            hint="difference between the two 15-day periods"
          />
        </div>
      ) : null}

      <DataQualityMonitor />

      <div className="grid md:grid-cols-[1.6fr_1fr] gap-6">
        <div className="flex flex-col gap-6">
          <Panel>
            <SectionLabel>Incidents in the last 30 days · reported date, then occurrence-date fallback</SectionLabel>
            {campusLoading || trend.loading ? (
              <LoadingState label="Loading daily incident trend" />
            ) : campusUnavailable ? (
              <StateMessage message="No trend data for the unavailable campus selection." />
            ) : trend.error ? (
              <StateMessage message={`Couldn't load trend data: ${trend.error.message}`} onRetry={trend.refresh} />
            ) : trendData.length === 0 ? (
              <StateMessage message="No incidents in this date range." />
            ) : (
              <TrendLineChart data={trendData} />
            )}
          </Panel>

          <Panel>
            <SectionLabel>Top offense types · current campus filter, last 30 days</SectionLabel>
            {campusLoading || offenses.loading ? (
              <LoadingState label="Loading offense aggregates" />
            ) : campusUnavailable ? (
              <StateMessage message="No offense data for the unavailable campus selection." />
            ) : offenses.error ? (
              <StateMessage message={`Couldn't load offense data: ${offenses.error.message}`} onRetry={offenses.refresh} />
            ) : offenseData.length === 0 ? (
              <StateMessage message="No offense aggregates in this date range." />
            ) : (
              <OffenseBarChart data={offenseData} />
            )}
          </Panel>

          <Panel>
            <SectionLabel>When incidents happen</SectionLabel>
            <StateMessage message="Day-of-week and time-of-day aggregates are not currently provided by the API." />
          </Panel>
        </div>

        <div className="flex flex-col gap-6">
          <Panel>
            <SectionLabel>Top campuses · all time, unfiltered by campus selection</SectionLabel>
            {overview.loading ? (
              <LoadingState label="Loading campus aggregates" />
            ) : overview.error ? (
              <StateMessage message={`Couldn't load campus aggregates: ${overview.error.message}`} onRetry={overview.refresh} />
            ) : campusData.length === 0 ? (
              <StateMessage message="No campus aggregates available." />
            ) : (
              <CampusBarChart data={campusData} />
            )}
          </Panel>

          <Panel>
            <SectionLabel>Recent incidents · reported-date filter, current campus selection</SectionLabel>
            {campusLoading || recent.loading ? (
              <LoadingState label="Loading recent incidents" />
            ) : campusUnavailable ? (
              <StateMessage message="No recent incidents for the unavailable campus selection." />
            ) : recent.error ? (
              <StateMessage message={`Couldn't load recent incidents: ${recent.error.message}`} onRetry={recent.refresh} />
            ) : (
              <RecentIncidents incidents={recent.data?.data ?? []} />
            )}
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
