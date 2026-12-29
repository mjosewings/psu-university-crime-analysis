import { useOffenseAnalytics, useTrendAnalytics } from '../hooks/useAnalytics'
import { useCampuses } from '../hooks/useCampuses'
import { OffenseBarChart } from '../components/charts/OffenseBarChart'
import { Panel, SectionLabel } from '../components/layout/Panel'
import { LoadingState } from '../components/feedback/LoadingState'
import type { DateRange } from '../types/api'

export function OffenseTypes({ campus, dateRange }: { campus: string; dateRange: DateRange }) {
  const campuses = useCampuses()
  const campusId = campus === 'All campuses'
    ? undefined
    : campuses.data?.data.find((item) => item.campus_name === campus)?.campus_id
  const campusLoading = campus !== 'All campuses' && campuses.data === null && campuses.error === null
  const campusUnavailable = campus !== 'All campuses' && (
    campuses.error !== null || (campuses.data !== null && campusId === undefined)
  )
  const params = { campus_id: campusId, ...dateRange }
  const offenses = useOffenseAnalytics({ ...params, limit: 100 })
  const trend = useTrendAnalytics({ ...params, interval: 'day' })
  const offenseData = offenses.data?.map((item) => ({
    offense: item.offense_description || item.offense_code,
    count: item.incident_count,
  })) ?? []
  const total = trend.data?.reduce((sum, item) => sum + item.incident_count, 0) ?? 0
  const loading = campusLoading || offenses.loading || trend.loading
  const error = campuses.error || offenses.error || trend.error

  return (
    <div className="p-4 flex flex-col gap-6 sm:p-6">
      <Panel>
        <SectionLabel>Offense types · reported date with occurrence-date fallback</SectionLabel>
        {loading ? (
          <LoadingState label="Loading offense analytics" />
        ) : campusUnavailable ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            The selected campus could not be matched to the campus API.
          </p>
        ) : error ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            Couldn't load offense analytics: {error.message}{' '}
            <button
              type="button"
              className="underline"
              onClick={campuses.error ? campuses.refresh : offenses.error ? offenses.refresh : trend.refresh}
            >
              Retry
            </button>
          </p>
        ) : offenseData.length === 0 ? (
          <p className="py-6 text-center text-sm" style={{ color: 'var(--text-muted)' }}>No offense aggregates in this date range.</p>
        ) : (
          <OffenseBarChart data={offenseData} />
        )}
      </Panel>

      <Panel>
        <SectionLabel>Share of incidents in the selected filters</SectionLabel>
        {loading ? (
          <LoadingState label="Loading offense shares" />
        ) : campusUnavailable ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>No data for the unavailable campus selection.</p>
        ) : error ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            Couldn't calculate offense shares: {error.message}{' '}
            <button
              type="button"
              className="underline"
              onClick={campuses.error ? campuses.refresh : offenses.error ? offenses.refresh : trend.refresh}
            >
              Retry
            </button>
          </p>
        ) : offenseData.length === 0 || total === 0 ? (
          <p className="py-6 text-center text-sm" style={{ color: 'var(--text-muted)' }}>No offense shares in this date range.</p>
        ) : (
          <div className="flex flex-col gap-3">
            {offenseData.map((offense) => {
              const percentage = Math.round((offense.count / total) * 100)
              return (
                <div key={offense.offense} className="flex items-center gap-3 text-sm">
                  <span className="w-36 shrink-0 truncate" style={{ color: 'var(--text-primary)' }}>
                    {offense.offense}
                  </span>
                  <div
                    className="flex-1 h-2 rounded-full"
                    role="progressbar"
                    aria-label={`${offense.offense} share of incidents`}
                    aria-valuemin={0}
                    aria-valuemax={100}
                    aria-valuenow={percentage}
                    style={{ background: 'var(--surface-sunken)' }}
                  >
                    <div
                      className="h-2 rounded-full"
                      style={{ width: `${Math.min(percentage, 100)}%`, background: 'var(--chart-accent)' }}
                    />
                  </div>
                  <span className="w-10 shrink-0 text-right font-mono text-xs" style={{ color: 'var(--text-muted)' }}>
                    {percentage}%
                  </span>
                </div>
              )
            })}
          </div>
        )}
      </Panel>
    </div>
  )
}
