import { useEffect, useState, type FormEvent } from 'react'
import {
  useIngestionRun,
  useIngestionRuns,
} from '../hooks/useIngestionRuns'
import {
  useQualityIssues,
  useQuarantinedRecord,
  useQuarantinedRecords,
  useUpdateQuarantineReview,
} from '../hooks/useQuality'
import { Panel, SectionLabel } from '../components/layout/Panel'
import { LoadingState } from '../components/feedback/LoadingState'
import type { QualityIssueParams, QuarantineStatus } from '../types/api'

type QualityTab = 'quarantine' | 'issues' | 'runs'

const PAGE_SIZE = 50

function formatTimestamp(value: string | null | undefined) {
  if (!value) return 'Not recorded'
  const date = new Date(value)
  return Number.isNaN(date.getTime()) ? 'Invalid date' : date.toLocaleString()
}

function JsonValue({ value }: { value: unknown }) {
  return (
    <pre
      className="max-h-80 overflow-auto whitespace-pre-wrap break-words rounded-card border p-3 text-xs"
      style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-secondary)', background: 'var(--surface-sunken)' }}
    >
      {JSON.stringify(value, null, 2) ?? 'null'}
    </pre>
  )
}

function QuarantineTab() {
  const [statusFilter, setStatusFilter] = useState<QuarantineStatus | ''>('pending')
  const [page, setPage] = useState(0)
  const [selectedId, setSelectedId] = useState<number | null>(null)
  const list = useQuarantinedRecords({
    status: statusFilter || undefined,
    limit: PAGE_SIZE + 1,
    offset: page * PAGE_SIZE,
  })
  const allRecords = list.data?.data ?? []
  const records = allRecords.slice(0, PAGE_SIZE)
  const hasNextPage = allRecords.length > PAGE_SIZE
  const recordId = records.some((item) => item.quarantine_id === selectedId)
    ? selectedId
    : records[0]?.quarantine_id ?? null
  const record = useQuarantinedRecord(recordId)
  const review = useUpdateQuarantineReview()
  const [reviewStatus, setReviewStatus] = useState<QuarantineStatus>('pending')
  const [reviewNotes, setReviewNotes] = useState('')
  const [saveMessage, setSaveMessage] = useState<string | null>(null)

  useEffect(() => {
    setPage(0)
    setSelectedId(null)
  }, [statusFilter])

  useEffect(() => {
    if (record.data) {
      setReviewStatus(record.data.status)
      setReviewNotes(record.data.review_notes ?? '')
    }
  }, [record.data?.quarantine_id, record.data?.status, record.data?.review_notes])

  async function saveReview(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!record.data) return
    setSaveMessage(null)
    try {
      await review.mutate({
        quarantineId: record.data.quarantine_id,
        update: { status: reviewStatus, review_notes: reviewNotes },
      })
      setSaveMessage('Review saved. This record remains quarantined and is not added to incident analytics.')
      record.refresh()
      list.refresh()
    } catch {
      setSaveMessage(null)
    }
  }

  return (
    <div className="grid gap-6 xl:grid-cols-[minmax(16rem,0.8fr)_minmax(0,1.5fr)]">
      <Panel>
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <SectionLabel>Quarantined records</SectionLabel>
          <label className="flex items-center gap-2 text-xs" style={{ color: 'var(--text-secondary)' }}>
            Status
            <select
              value={statusFilter}
              onChange={(event) => setStatusFilter(event.target.value as QuarantineStatus | '')}
              className="rounded-card border bg-transparent px-2 py-1.5 text-sm"
              style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
            >
              <option value="">All statuses</option>
              <option value="pending">Pending</option>
              <option value="reviewed">Reviewed</option>
              <option value="resolved">Resolved</option>
            </select>
          </label>
        </div>
        {list.loading ? (
          <LoadingState label="Loading quarantined records" />
        ) : list.error ? (
          <div className="py-6 text-center">
            <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>{list.error.message}</p>
            <button type="button" className="mt-2 text-sm underline" onClick={list.refresh}>Retry</button>
          </div>
        ) : records.length === 0 ? (
          <p className="py-6 text-center text-sm" style={{ color: 'var(--text-muted)' }}>No quarantined records for this status.</p>
        ) : (
          <div className="flex flex-col">
            {records.map((item) => (
              <button
                key={item.quarantine_id}
                type="button"
                aria-pressed={recordId === item.quarantine_id}
                onClick={() => setSelectedId(item.quarantine_id)}
                className="border-b px-2 py-3 text-left last:border-b-0"
                style={{
                  borderColor: 'var(--border-hairline)',
                  background: recordId === item.quarantine_id ? 'var(--surface-sunken)' : 'transparent',
                }}
              >
                <span className="block text-sm font-medium" style={{ color: 'var(--text-primary)' }}>
                  {item.incident_number || item.source_record_key}
                </span>
                <span className="mt-1 block text-xs" style={{ color: 'var(--text-muted)' }}>
                  Run {item.run_id} · {item.status} · {formatTimestamp(item.created_at)}
                </span>
              </button>
            ))}
          </div>
        )}
        <div className="mt-4 flex items-center justify-between border-t pt-3" style={{ borderColor: 'var(--border-hairline)' }}>
          <button
            type="button"
            disabled={page === 0 || list.loading}
            onClick={() => setPage((current) => Math.max(0, current - 1))}
            className="rounded-card border px-3 py-1.5 text-sm disabled:opacity-40"
            style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-secondary)' }}
          >
            Previous
          </button>
          <span className="text-xs" style={{ color: 'var(--text-muted)' }}>Page {page + 1}</span>
          <button
            type="button"
            disabled={!hasNextPage || list.loading}
            onClick={() => setPage((current) => current + 1)}
            className="rounded-card border px-3 py-1.5 text-sm disabled:opacity-40"
            style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-secondary)' }}
          >
            Next
          </button>
        </div>
      </Panel>

      <div className="flex flex-col gap-6">
        {record.loading ? (
          <Panel><LoadingState label="Loading preserved source and normalized record" /></Panel>
        ) : record.error ? (
          <Panel>
            <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>{record.error.message}</p>
            <button type="button" className="mt-2 text-sm underline" onClick={record.refresh}>Retry</button>
          </Panel>
        ) : !record.data ? (
          <Panel>
            <SectionLabel>Quarantine record</SectionLabel>
            <p className="py-6 text-sm" style={{ color: 'var(--text-muted)' }}>Select a record to review its stored source data.</p>
          </Panel>
        ) : (
          <>
            <Panel>
              <SectionLabel>Preserved source and normalized values</SectionLabel>
              <p className="mb-3 text-sm" style={{ color: 'var(--text-primary)' }}>
                {record.data.incident_number || record.data.source_record_key} · run {record.data.run_id}
              </p>
              <details className="mb-3">
                <summary className="mb-2 cursor-pointer text-sm" style={{ color: 'var(--text-secondary)' }}>Original source payload</summary>
                <JsonValue value={record.data.raw_source_payload} />
              </details>
              <details className="mb-3">
                <summary className="mb-2 cursor-pointer text-sm" style={{ color: 'var(--text-secondary)' }}>Normalized payload</summary>
                <JsonValue value={record.data.normalized_payload} />
              </details>
              <details>
                <summary className="mb-2 cursor-pointer text-sm" style={{ color: 'var(--text-secondary)' }}>Validation issue codes</summary>
                <JsonValue value={record.data.issue_codes} />
              </details>
            </Panel>

            <Panel>
              <SectionLabel>Review decision</SectionLabel>
              <p className="mb-3 text-xs" style={{ color: 'var(--text-muted)' }}>
                Reviewing or resolving a record does not approve it for analytics or promote it to the incident database.
              </p>
              <form onSubmit={saveReview} className="flex flex-col gap-3">
                <label className="flex flex-col gap-1 text-xs" style={{ color: 'var(--text-secondary)' }}>
                  Review status
                  <select
                    value={reviewStatus}
                    onChange={(event) => setReviewStatus(event.target.value as QuarantineStatus)}
                    className="rounded-card border bg-transparent px-3 py-2 text-sm"
                    style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
                  >
                    <option value="pending">Pending</option>
                    <option value="reviewed">Reviewed</option>
                    <option value="resolved">Resolved</option>
                  </select>
                </label>
                <label className="flex flex-col gap-1 text-xs" style={{ color: 'var(--text-secondary)' }}>
                  Review notes
                  <textarea
                    value={reviewNotes}
                    onChange={(event) => setReviewNotes(event.target.value)}
                    rows={3}
                    className="rounded-card border bg-transparent px-3 py-2 text-sm"
                    style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
                  />
                </label>
                {review.error && <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>{review.error.message}</p>}
                {saveMessage && <p className="text-sm" role="status" style={{ color: 'var(--text-secondary)' }}>{saveMessage}</p>}
                <button
                  type="submit"
                  disabled={review.loading}
                  className="self-start rounded-card border px-4 py-2 text-sm disabled:opacity-50"
                  style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
                >
                  {review.loading ? 'Saving…' : 'Save review'}
                </button>
              </form>
            </Panel>
          </>
        )}
      </div>
    </div>
  )
}

function IssuesTab() {
  const [severity, setSeverity] = useState<QualityIssueParams['severity'] | ''>('')
  const [resolvedFilter, setResolvedFilter] = useState<'all' | 'open' | 'resolved'>('all')
  const [page, setPage] = useState(0)
  const issues = useQualityIssues({
    severity: severity || undefined,
    resolved: resolvedFilter === 'all' ? undefined : resolvedFilter === 'resolved',
    limit: PAGE_SIZE + 1,
    offset: page * PAGE_SIZE,
  })
  const allIssues = issues.data?.data ?? []
  const visibleIssues = allIssues.slice(0, PAGE_SIZE)
  const hasNextPage = allIssues.length > PAGE_SIZE

  useEffect(() => setPage(0), [severity, resolvedFilter])

  return (
    <Panel>
      <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
        <SectionLabel>Validation issue history</SectionLabel>
        <div className="flex flex-wrap gap-2">
          <label className="flex items-center gap-2 text-xs" style={{ color: 'var(--text-secondary)' }}>
            Severity
            <select
              value={severity}
              onChange={(event) => setSeverity(event.target.value as QualityIssueParams['severity'] | '')}
              className="rounded-card border bg-transparent px-2 py-1.5 text-sm"
              style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
            >
              <option value="">All</option>
              <option value="info">Info</option>
              <option value="warning">Warning</option>
              <option value="error">Error</option>
            </select>
          </label>
          <label className="flex items-center gap-2 text-xs" style={{ color: 'var(--text-secondary)' }}>
            Resolution
            <select
              value={resolvedFilter}
              onChange={(event) => setResolvedFilter(event.target.value as 'all' | 'open' | 'resolved')}
              className="rounded-card border bg-transparent px-2 py-1.5 text-sm"
              style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
            >
              <option value="all">All</option>
              <option value="open">Open</option>
              <option value="resolved">Resolved</option>
            </select>
          </label>
        </div>
      </div>
      {issues.loading ? (
        <LoadingState label="Loading validation issue history" />
      ) : issues.error ? (
        <div className="py-8 text-center">
          <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>{issues.error.message}</p>
          <button type="button" className="mt-2 text-sm underline" onClick={issues.refresh}>Retry</button>
        </div>
      ) : !issues.data?.data.length ? (
        <p className="py-8 text-center text-sm" style={{ color: 'var(--text-muted)' }}>No validation issues match these filters.</p>
      ) : (
        <>
          <div className="divide-y" style={{ borderColor: 'var(--border-hairline)' }}>
            {visibleIssues.map((issue) => (
              <article key={issue.issue_id} className="py-3">
                <div className="flex flex-wrap items-baseline justify-between gap-2">
                  <h2 className="text-sm font-medium" style={{ color: 'var(--text-primary)' }}>{issue.issue_code}</h2>
                  <span className="text-xs" style={{ color: 'var(--text-muted)' }}>
                    {issue.severity} · run {issue.run_id} · {formatTimestamp(issue.created_at)}
                  </span>
                </div>
                <p className="mt-1 text-sm" style={{ color: 'var(--text-secondary)' }}>{issue.details}</p>
                <p className="mt-1 text-xs" style={{ color: 'var(--text-muted)' }}>
                  Field: {issue.field_name || 'Not specified'} · Incident: {issue.incident_id ?? 'Not linked'} · {issue.resolved_at ? `Resolved ${formatTimestamp(issue.resolved_at)}` : 'Open'}
                </p>
              </article>
            ))}
          </div>
          <div className="mt-4 flex items-center justify-between border-t pt-3" style={{ borderColor: 'var(--border-hairline)' }}>
            <button
              type="button"
              disabled={page === 0 || issues.loading}
              onClick={() => setPage((current) => Math.max(0, current - 1))}
              className="rounded-card border px-3 py-1.5 text-sm disabled:opacity-40"
              style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-secondary)' }}
            >
              Previous
            </button>
            <span className="text-xs" style={{ color: 'var(--text-muted)' }}>Page {page + 1}</span>
            <button
              type="button"
              disabled={!hasNextPage || issues.loading}
              onClick={() => setPage((current) => current + 1)}
              className="rounded-card border px-3 py-1.5 text-sm disabled:opacity-40"
              style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-secondary)' }}
            >
              Next
            </button>
          </div>
        </>
      )}
    </Panel>
  )
}

function RunsTab() {
  const runs = useIngestionRuns(50)
  const [selectedId, setSelectedId] = useState<number | null>(null)
  const selectedRunId = runs.data?.data.some((run) => run.run_id === selectedId)
    ? selectedId
    : null
  const detail = useIngestionRun(selectedRunId)

  return (
    <div className="grid gap-6 xl:grid-cols-[minmax(0,1fr)_minmax(16rem,0.8fr)]">
      <Panel>
        <SectionLabel>Recent ingestion runs</SectionLabel>
        {runs.loading ? (
          <LoadingState label="Loading ingestion runs" />
        ) : runs.error ? (
          <div className="py-8 text-center">
            <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>{runs.error.message}</p>
            <button type="button" className="mt-2 text-sm underline" onClick={runs.refresh}>Retry</button>
          </div>
        ) : !runs.data?.data.length ? (
          <p className="py-8 text-center text-sm" style={{ color: 'var(--text-muted)' }}>No ingestion runs found.</p>
        ) : (
          <div className="flex flex-col">
            {runs.data.data.map((run) => (
              <button
                key={run.run_id}
                type="button"
                aria-pressed={selectedRunId === run.run_id}
                onClick={() => setSelectedId(run.run_id)}
                className="border-b px-2 py-3 text-left last:border-b-0"
                style={{
                  borderColor: 'var(--border-hairline)',
                  background: selectedRunId === run.run_id ? 'var(--surface-sunken)' : 'transparent',
                }}
              >
                <span className="flex flex-wrap items-baseline justify-between gap-2">
                  <span className="text-sm font-medium" style={{ color: 'var(--text-primary)' }}>Run {run.run_id}</span>
                  <span className="text-xs" style={{ color: 'var(--text-secondary)' }}>{run.status}</span>
                </span>
                <span className="mt-1 block text-xs" style={{ color: 'var(--text-muted)' }}>
                  Started {formatTimestamp(run.started_at)} · fetched {run.fetched_count ?? run.records_fetched ?? 0}
                </span>
                <span className="mt-1 block text-xs" style={{ color: 'var(--text-muted)' }}>
                  Inserted {run.inserted_count ?? run.records_inserted ?? 0} · updated {run.updated_count ?? run.records_updated ?? 0} · unchanged {run.unchanged_count ?? run.records_unchanged ?? 0} · skipped {run.skipped_count ?? run.records_skipped ?? 0}
                </span>
              </button>
            ))}
          </div>
        )}
      </Panel>

      <Panel>
        <SectionLabel>Run details</SectionLabel>
        {!selectedRunId ? (
          <p className="py-6 text-sm" style={{ color: 'var(--text-muted)' }}>Select a run to inspect its full record.</p>
        ) : detail.loading ? (
          <LoadingState label="Loading ingestion run details" />
        ) : detail.error ? (
          <div>
            <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>{detail.error.message}</p>
            <button type="button" className="mt-2 text-sm underline" onClick={detail.refresh}>Retry</button>
          </div>
        ) : detail.data ? (
          <JsonValue value={detail.data} />
        ) : null}
      </Panel>
    </div>
  )
}

export function Quality() {
  const [tab, setTab] = useState<QualityTab>('quarantine')
  const tabs: Array<{ id: QualityTab; label: string }> = [
    { id: 'quarantine', label: 'Quarantine review' },
    { id: 'issues', label: 'Issue history' },
    { id: 'runs', label: 'Ingestion runs' },
  ]

  return (
    <div className="p-4 flex flex-col gap-6 sm:p-6">
      <p className="text-sm" style={{ color: 'var(--text-secondary)' }}>
        Quarantined records are separate from the incident dataset. Review status changes do not promote a record into analytics.
      </p>
      <div className="flex flex-wrap gap-2" role="group" aria-label="Data quality sections">
        {tabs.map((item) => (
          <button
            key={item.id}
            id={`quality-tab-${item.id}`}
            type="button"
            aria-pressed={tab === item.id}
            onClick={() => setTab(item.id)}
            className="rounded-card border px-3 py-2 text-sm"
            style={{
              borderColor: 'var(--border-hairline)',
              color: tab === item.id ? 'var(--text-primary)' : 'var(--text-secondary)',
              background: tab === item.id ? 'var(--surface-sunken)' : 'transparent',
            }}
          >
            {item.label}
          </button>
        ))}
      </div>
      <div id="quality-panel">
        {tab === 'quarantine' ? <QuarantineTab /> : tab === 'issues' ? <IssuesTab /> : <RunsTab />}
      </div>
    </div>
  )
}