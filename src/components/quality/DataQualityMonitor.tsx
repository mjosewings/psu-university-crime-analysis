import { useEffect, useState } from 'react'
import { fetchQualitySummary, type QualitySummary } from '../../api/client'
import { Panel, SectionLabel } from '../layout/Panel'

const REVIEW_STATES = [
  { key: 'pending', label: 'Pending review' },
  { key: 'reviewed', label: 'Reviewed' },
  { key: 'resolved', label: 'Resolved' },
] as const

export function DataQualityMonitor() {
  const [summary, setSummary] = useState<QualitySummary | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    fetchQualitySummary()
      .then((data) => {
        if (!cancelled) setSummary(data)
      })
      .catch((cause: unknown) => {
        if (!cancelled) {
          setError(cause instanceof Error ? cause.message : 'Quality data is unavailable.')
        }
      })

    return () => {
      cancelled = true
    }
  }, [])

  return (
    <Panel>
      <SectionLabel>Data quality monitor</SectionLabel>
      {error ? (
        <p className="text-sm" style={{ color: 'var(--text-muted)' }}>
          Live quality data is unavailable. Start the API or set{' '}
          <code>VITE_API_URL</code> to its base URL.
        </p>
      ) : !summary ? (
        <p className="text-sm" style={{ color: 'var(--text-muted)' }}>
          Loading quality data…
        </p>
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