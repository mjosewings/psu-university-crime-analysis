import { useEffect, useState } from 'react'
import { useCampuses } from '../hooks/useCampuses'
import { useIncidentList } from '../hooks/useIncidentList'
import { Panel, SectionLabel } from '../components/layout/Panel'
import { LoadingState } from '../components/feedback/LoadingState'
import type { IncidentRecord } from '../types/incident'

const PAGE_SIZE = 25

interface IncidentFilters {
  search?: string
  start_date?: string
  end_date?: string
}

function formatDateTime(value: string | null) {
  if (!value) return 'Not recorded'
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return 'Invalid date'
  return date.toLocaleString(undefined, {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
  })
}

function IncidentDetails({ incident }: { incident: IncidentRecord }) {
  const fields = [
    ['Campus', incident.campus_name || 'Not resolved'],
    ['Reported', formatDateTime(incident.reported_at)],
    ['Occurred from', formatDateTime(incident.occurred_start)],
    ['Occurred until', formatDateTime(incident.occurred_end)],
    ['Location', incident.location || 'Not recorded'],
  ]

  return (
    <Panel>
      <SectionLabel>Incident details</SectionLabel>
      <h2 className="text-lg font-medium break-words" style={{ color: 'var(--text-primary)' }}>
        {incident.incident_number || `Incident ${incident.incident_id}`}
      </h2>
      <p className="mt-2 text-sm" style={{ color: 'var(--text-secondary)' }}>
        {incident.nature_of_incident || 'No incident description provided.'}
      </p>
      <dl className="mt-4 space-y-3">
        {fields.map(([label, value]) => (
          <div key={label}>
            <dt className="text-xs" style={{ color: 'var(--text-muted)' }}>{label}</dt>
            <dd className="text-sm" style={{ color: 'var(--text-primary)' }}>{value}</dd>
          </div>
        ))}
      </dl>
      <div className="mt-4">
        <p className="text-xs" style={{ color: 'var(--text-muted)' }}>Offense codes</p>
        {incident.offenses.length === 0 ? (
          <p className="text-sm mt-1" style={{ color: 'var(--text-secondary)' }}>No offense codes recorded.</p>
        ) : (
          <ul className="mt-1 flex flex-wrap gap-2">
            {incident.offenses.map((offense) => (
              <li
                key={offense}
                className="rounded border px-2 py-1 text-xs"
                style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-secondary)' }}
              >
                {offense}
              </li>
            ))}
          </ul>
        )}
      </div>
      <p className="mt-4 text-xs" style={{ color: 'var(--text-muted)' }}>
        Read-only details from the incident list response.
      </p>
    </Panel>
  )
}

export function Incidents({ campus }: { campus: string }) {
  const campuses = useCampuses()
  const [filters, setFilters] = useState<IncidentFilters>({})
  const [searchDraft, setSearchDraft] = useState('')
  const [startDateDraft, setStartDateDraft] = useState('')
  const [endDateDraft, setEndDateDraft] = useState('')
  const [filterError, setFilterError] = useState<string | null>(null)
  const [page, setPage] = useState(0)
  const [selectedId, setSelectedId] = useState<number | null>(null)

  const campusId = campus === 'All campuses'
    ? undefined
    : campuses.data?.data.find((item) => item.campus_name === campus)?.campus_id
  const campusLoading = campus !== 'All campuses' && campuses.data === null && campuses.error === null
  const campusUnavailable = campus !== 'All campuses' && (
    campuses.error !== null || (campuses.data !== null && campusId === undefined)
  )
  const incidents = useIncidentList({
    campus_id: campusId,
    start_date: filters.start_date,
    end_date: filters.end_date,
    search: filters.search,
    limit: PAGE_SIZE,
    offset: page * PAGE_SIZE,
  })

  useEffect(() => {
    setPage(0)
  }, [campus, filters])

  const records = incidents.data?.data ?? []
  const selected = records.find((record) => record.incident_id === selectedId) ?? records[0] ?? null
  const total = incidents.data?.total ?? 0
  const offset = page * PAGE_SIZE
  const pageCount = Math.ceil(total / PAGE_SIZE)

  function submitFilters(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (startDateDraft && endDateDraft && startDateDraft > endDateDraft) {
      setFilterError('The start date must be on or before the end date.')
      return
    }
    setFilterError(null)
    setPage(0)
    setFilters({
      search: searchDraft.trim() || undefined,
      start_date: startDateDraft || undefined,
      end_date: endDateDraft || undefined,
    })
  }

  return (
    <div className="p-4 flex flex-col gap-6 sm:p-6">
      <Panel>
        <SectionLabel>Search the daily crime log</SectionLabel>
        <form onSubmit={submitFilters} className="grid gap-3 md:grid-cols-[minmax(12rem,2fr)_1fr_1fr_auto] md:items-end">
          <label className="flex flex-col gap-1 text-xs" style={{ color: 'var(--text-secondary)' }}>
            Search incident, description, location, campus, or offense
            <input
              type="search"
              value={searchDraft}
              onChange={(event) => setSearchDraft(event.target.value)}
              className="rounded-card border bg-transparent px-3 py-2 text-sm"
              style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
            />
          </label>
          <label className="flex flex-col gap-1 text-xs" style={{ color: 'var(--text-secondary)' }}>
            Reported from
            <input
              type="date"
              value={startDateDraft}
              onChange={(event) => setStartDateDraft(event.target.value)}
              className="rounded-card border bg-transparent px-3 py-2 text-sm"
              style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
            />
          </label>
          <label className="flex flex-col gap-1 text-xs" style={{ color: 'var(--text-secondary)' }}>
            Reported through
            <input
              type="date"
              min={startDateDraft || undefined}
              value={endDateDraft}
              onChange={(event) => setEndDateDraft(event.target.value)}
              className="rounded-card border bg-transparent px-3 py-2 text-sm"
              style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
            />
          </label>
          <button
            type="submit"
            className="rounded-card border px-4 py-2 text-sm"
            style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
          >
            Apply filters
          </button>
        </form>
        <p className="mt-3 text-xs" style={{ color: 'var(--text-muted)' }}>
          Campus filtering follows the campus selected in the top bar. Date filters apply to reported date.
        </p>
        {filterError && <p className="mt-2 text-sm" role="alert" style={{ color: 'var(--status-high)' }}>{filterError}</p>}
      </Panel>

      {campuses.error && campus !== 'All campuses' && (
        <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
          Couldn't load campuses: {campuses.error.message}{' '}
          <button type="button" className="underline" onClick={campuses.refresh}>Retry</button>
        </p>
      )}

      {campusUnavailable ? (
        <p className="text-sm" role="status" style={{ color: 'var(--text-muted)' }}>
          The selected campus could not be matched to the campus API. Select another campus to continue.
        </p>
      ) : campusLoading || incidents.loading ? (
        <LoadingState label="Loading incident records" />
      ) : incidents.error ? (
        <div className="py-6 text-center">
          <p className="text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            Couldn't load incidents: {incidents.error.message}
          </p>
          <button
            type="button"
            onClick={incidents.refresh}
            className="mt-2 text-sm underline"
            style={{ color: 'var(--text-secondary)' }}
          >
            Retry
          </button>
        </div>
      ) : (
        <div className="grid gap-6 lg:grid-cols-[1.4fr_1fr]">
          <Panel>
            <div className="mb-3 flex flex-wrap items-baseline justify-between gap-2">
              <SectionLabel>Incident records</SectionLabel>
              <span className="text-xs" style={{ color: 'var(--text-muted)' }}>
                {total === 0 ? '0 results' : `${offset + 1}–${Math.min(offset + PAGE_SIZE, total)} of ${total}`}
              </span>
            </div>
            {records.length === 0 ? (
              <p className="py-8 text-center text-sm" style={{ color: 'var(--text-muted)' }}>
                {total === 0 ? 'No incidents match these filters.' : 'No records on this page. Go to the previous page.'}
              </p>
            ) : (
              <div className="-mx-4 overflow-x-auto sm:mx-0">
                <table className="w-full min-w-[640px] border-collapse text-left text-sm">
                  <thead>
                    <tr className="border-y" style={{ borderColor: 'var(--border-hairline)', background: 'var(--surface-sunken)' }}>
                      <th scope="col" className="px-3 py-2 text-xs font-semibold uppercase tracking-wide" style={{ color: 'var(--text-secondary)' }}>Incident</th>
                      <th scope="col" className="px-3 py-2 text-xs font-semibold uppercase tracking-wide" style={{ color: 'var(--text-secondary)' }}>Reported</th>
                      <th scope="col" className="px-3 py-2 text-xs font-semibold uppercase tracking-wide" style={{ color: 'var(--text-secondary)' }}>Nature / offense</th>
                      <th scope="col" className="px-3 py-2 text-xs font-semibold uppercase tracking-wide" style={{ color: 'var(--text-secondary)' }}>Location</th>
                    </tr>
                  </thead>
                  <tbody>
                    {records.map((record) => {
                      const active = selected?.incident_id === record.incident_id
                      return (
                        <tr
                          key={record.incident_id}
                          className="border-b"
                          style={{
                            borderColor: 'var(--border-hairline)',
                            background: active ? 'var(--surface-sunken)' : 'transparent',
                          }}
                        >
                          <td className="px-3 py-3 align-top">
                            <button
                              type="button"
                              aria-pressed={active}
                              onClick={() => setSelectedId(record.incident_id)}
                              className="text-left font-medium hover:underline"
                              style={{ color: 'var(--chart-accent)' }}
                            >
                              {record.incident_number || `Incident ${record.incident_id}`}
                            </button>
                            <span className="mt-1 block text-xs" style={{ color: 'var(--text-muted)' }}>
                              {record.campus_name || 'Campus unavailable'}
                            </span>
                          </td>
                          <td className="whitespace-nowrap px-3 py-3 align-top text-xs" style={{ color: 'var(--text-secondary)' }}>
                            {formatDateTime(record.reported_at)}
                          </td>
                          <td className="max-w-64 px-3 py-3 align-top" style={{ color: 'var(--text-secondary)' }}>
                            {record.nature_of_incident || record.offenses.join(', ') || 'Description unavailable'}
                          </td>
                          <td className="max-w-48 px-3 py-3 align-top text-xs" style={{ color: 'var(--text-secondary)' }}>
                            {record.location || 'Location unavailable'}
                          </td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            )}

            <div className="mt-4 flex items-center justify-between border-t pt-3" style={{ borderColor: 'var(--border-hairline)' }}>
              <button
                type="button"
                disabled={page === 0 || incidents.loading}
                onClick={() => setPage((current) => Math.max(0, current - 1))}
                className="rounded-card border px-3 py-1.5 text-sm disabled:opacity-40"
                style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-secondary)' }}
              >
                Previous
              </button>
              <span className="text-xs" style={{ color: 'var(--text-muted)' }}>
                {pageCount === 0 ? 'Page 0 of 0' : `Page ${page + 1} of ${pageCount}`}
              </span>
              <button
                type="button"
                disabled={offset + PAGE_SIZE >= total || incidents.loading}
                onClick={() => setPage((current) => current + 1)}
                className="rounded-card border px-3 py-1.5 text-sm disabled:opacity-40"
                style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-secondary)' }}
              >
                Next
              </button>
            </div>
          </Panel>

          {selected ? (
            <IncidentDetails incident={selected} />
          ) : (
            <Panel>
              <SectionLabel>Incident details</SectionLabel>
              <p className="py-6 text-sm" style={{ color: 'var(--text-muted)' }}>
                Select an incident to inspect its available details.
              </p>
            </Panel>
          )}
        </div>
      )}
    </div>
  )
}