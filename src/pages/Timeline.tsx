import { useTrendAnalytics } from '../hooks/useAnalytics'
import { useCampuses } from '../hooks/useCampuses'
import { useIncidentList } from '../hooks/useIncidentList'
import { TrendLineChart } from '../components/charts/TrendLineChart'
import { RecentIncidents } from '../components/feed/RecentIncidents'
import { Panel, SectionLabel } from '../components/layout/Panel'
import { LoadingState } from '../components/feedback/LoadingState'
import type { DateRange } from '../types/api'

export function Timeline({ campus, dateRange }: { campus: string; dateRange: DateRange }) {
  const campuses = useCampuses()
  const campusId = campus === 'All campuses'
    ? undefined
    : campuses.data?.data.find((item) => item.campus_name === campus)?.campus_id
  const campusLoading = campus !== 'All campuses' && campuses.data === null && campuses.error === null
  const campusUnavailable = campus !== 'All campuses' && (
    campuses.error !== null || (campuses.data !== null && campusId === undefined)
  )
  const trend = useTrendAnalytics({ campus_id: campusId, ...dateRange, interval: 'day' })
  const recent = useIncidentList({ campus_id: campusId, limit: 20, offset: 0 })
  const trendData = trend.data?.map((item) => ({ date: item.period, count: item.incident_count })) ?? []
  const loading = campusLoading || trend.loading || recent.loading
  const error = campuses.error || trend.error || recent.error

  return (
    <div className="p-4 flex flex-col gap-6 sm:p-6">
      <Panel>
        <SectionLabel>Incident trend · reported date with occurrence-date fallback</SectionLabel>
        {loading ? (
          <LoadingState label="Loading incident trend" />
        ) : campusUnavailable ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>The selected campus is unavailable.</p>
        ) : error ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            Couldn't load timeline data: {error.message}{' '}
            <button
              type="button"
              className="underline"
              onClick={campuses.error ? campuses.refresh : trend.error ? trend.refresh : recent.refresh}
            >
              Retry
            </button>
          </p>
        ) : trendData.length === 0 ? (
          <p className="py-6 text-center text-sm" style={{ color: 'var(--text-muted)' }}>No incidents in this date range.</p>
        ) : (
          <TrendLineChart data={trendData} />
        )}
      </Panel>

      <Panel>
        <SectionLabel>When incidents happen</SectionLabel>
        <p className="py-4 text-sm" style={{ color: 'var(--text-muted)' }}>
          Day-of-week and time-of-day aggregates are not currently provided by the API.
        </p>
      </Panel>

      <Panel>
        <SectionLabel>Latest 20 incidents by reported date · campus selection only</SectionLabel>
        {loading ? (
          <LoadingState label="Loading recent incident records" />
        ) : campusUnavailable ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>The selected campus is unavailable.</p>
        ) : error ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            Couldn't load recent incidents: {error.message}{' '}
            <button type="button" className="underline" onClick={recent.refresh}>Retry</button>
          </p>
        ) : (
          <RecentIncidents incidents={recent.data?.data ?? []} />
        )}
      </Panel>
    </div>
  )
}
