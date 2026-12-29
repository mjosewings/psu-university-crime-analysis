import { useQualitySummary } from '../../hooks/useQuality'
import { Panel, SectionLabel } from '../layout/Panel'
import { LoadingState } from '../feedback/LoadingState'

const REVIEW_STATES = [
  { key: 'pending', label: 'Pending review' },
  { key: 'reviewed', label: 'Reviewed' },
  { key: 'resolved', label: 'Resolved' },
] as const

export function DataQualityMonitor() {
  const { data: summary, loading, error, refresh } = useQualitySummary()

  return (
    <Panel>
      <SectionLabel>Data quality monitor</SectionLabel>
      {error ? (
        <div>
          <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            Live quality data is unavailable: {error.message}
          </p>
          <button
            type="button"
            onClick={refresh}
            className="mt-2 text-sm underline"
            style={{ color: 'var(--text-secondary)' }}
          >
            Retry
          </button>
        </div>
      ) : loading || !summary ? (
        <LoadingState label="Loading data quality summary" />
      ) : (
        <div className="grid gap-5 md:grid-cols-[1fr_2fr]">
          <div>
            <p className="text-3xl font-semibold" style={{ color: 'var(--text-primary)' }}>
              {summary.latest_run_rejected}
            </p>
            <p className="text-sm" style={{ color: 'var(--text-secondary)' }}>
              Rejected records
              {summary.latest_run_id === null ? '' : ` · run ${summary.latest_run_id}`}
            </p>
            <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>
              Latest run containing rejected records
            </p>
          </div>

          <div className="grid gap-5 sm:grid-cols-2">
            <div>
              <p className="text-xs mb-2" style={{ color: 'var(--text-secondary)' }}>
                Review workflow
              </p>
              <div className="flex flex-wrap gap-3">
                {REVIEW_STATES.map(({ key, label }) => (
                  <div key={key}>
                    <p className="text-lg font-medium" style={{ color: 'var(--text-primary)' }}>
                      {summary.statuses[key]}
                    </p>
                    <p className="text-xs" style={{ color: 'var(--text-muted)' }}>{label}</p>
                  </div>
                ))}
              </div>
            </div>

            <div>
              <p className="text-xs mb-2" style={{ color: 'var(--text-secondary)' }}>
                Issue categories in that run
              </p>
              {summary.issue_categories.length === 0 ? (
                <p className="text-xs" style={{ color: 'var(--text-muted)' }}>
                  No recorded issue categories.
                </p>
              ) : (
                <ul className="space-y-1">
                  {summary.issue_categories.map((issue) => (
                    <li key={issue.code} className="flex justify-between gap-3 text-xs">
                      <span style={{ color: 'var(--text-secondary)' }}>{issue.label}</span>
                      <span style={{ color: 'var(--text-primary)' }}>{issue.count}</span>
                    </li>
                  ))}
                </ul>
              )}
            </div>
          </div>
        </div>
      )}
    </Panel>
  )
}