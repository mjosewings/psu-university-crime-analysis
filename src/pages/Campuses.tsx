import { useCampusAnalytics } from '../hooks/useAnalytics'
import { useCampuses } from '../hooks/useCampuses'
import { CampusBarChart } from '../components/charts/CampusBarChart'
import { Panel, SectionLabel } from '../components/layout/Panel'
import { LoadingState } from '../components/feedback/LoadingState'
import type { DateRange } from '../types/api'

export function Campuses({ campus, dateRange }: { campus: string; dateRange: DateRange }) {
  const campuses = useCampuses()
  const campusId = campus === 'All campuses'
    ? undefined
    : campuses.data?.data.find((item) => item.campus_name === campus)?.campus_id
  const campusLoading = campus !== 'All campuses' && campuses.data === null && campuses.error === null
  const campusUnavailable = campus !== 'All campuses' && (
    campuses.error !== null || (campuses.data !== null && campusId === undefined)
  )
  const analytics = useCampusAnalytics({ campus_id: campusId, ...dateRange })
  const data = analytics.data ?? []
  const chartData = data.map((item) => ({ name: item.campus_name, count: item.incident_count }))

  return (
    <div className="p-4 flex flex-col gap-6 sm:p-6">
      <Panel>
        <SectionLabel>Incidents by campus · reported date with occurrence-date fallback</SectionLabel>
        {campusLoading || analytics.loading ? (
          <LoadingState label="Loading campus analytics" />
        ) : campusUnavailable ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            {campuses.error ? `Couldn't load campus filters: ${campuses.error.message}` : 'The selected campus is unavailable.'}{' '}
            {campuses.error && <button type="button" className="underline" onClick={campuses.refresh}>Retry</button>}
          </p>
        ) : analytics.error ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            Couldn't load campus analytics: {analytics.error.message}{' '}
            <button type="button" className="underline" onClick={analytics.refresh}>Retry</button>
          </p>
        ) : chartData.length === 0 ? (
          <p className="py-6 text-center text-sm" style={{ color: 'var(--text-muted)' }}>No campus totals in this date range.</p>
        ) : (
          <CampusBarChart data={chartData} />
        )}
      </Panel>

      {!campusLoading && !campusUnavailable && !analytics.loading && !analytics.error && data.length > 0 && (
        <div className="grid grid-cols-2 md:grid-cols-3 gap-3">
          {data.map((item) => (
            <Panel key={item.campus_id}>
              <p className="text-sm" style={{ color: 'var(--text-primary)' }}>{item.campus_name}</p>
              <p className="font-display text-2xl mt-1" style={{ color: 'var(--text-primary)' }}>{item.incident_count}</p>
              <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>Incidents in selected range</p>
            </Panel>
          ))}
        </div>
      )}
    </div>
  )
}
