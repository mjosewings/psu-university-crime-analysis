import { useEffect, useState, type FormEvent } from 'react'
import { Panel } from '../layout/Panel'
import type { DateRange } from '../../types/api'

interface DateRangeControlsProps {
  value: DateRange
  onApply: (value: DateRange) => void
}

export function DateRangeControls({ value, onApply }: DateRangeControlsProps) {
  const [startDate, setStartDate] = useState(value.start_date)
  const [endDate, setEndDate] = useState(value.end_date)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    setStartDate(value.start_date)
    setEndDate(value.end_date)
  }, [value.start_date, value.end_date])

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (startDate > endDate) {
      setError('Start date must be on or before end date.')
      return
    }
    setError(null)
    onApply({ start_date: startDate, end_date: endDate })
  }

  return (
    <Panel>
      <form onSubmit={submit} className="flex flex-wrap items-end gap-3">
        <div className="mr-auto">
          <p className="text-sm font-medium" style={{ color: 'var(--text-primary)' }}>Analytics date range</p>
          <p className="mt-1 text-xs" style={{ color: 'var(--text-muted)' }}>
            Uses reported date, falling back to occurrence start date.
          </p>
        </div>
        <label htmlFor="analytics-start-date" className="flex flex-col gap-1 text-xs" style={{ color: 'var(--text-secondary)' }}>
          From
          <input
            id="analytics-start-date"
            type="date"
            required
            value={startDate}
            onChange={(event) => setStartDate(event.target.value)}
            className="rounded-card border bg-transparent px-3 py-2 text-sm"
            style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
          />
        </label>
        <label htmlFor="analytics-end-date" className="flex flex-col gap-1 text-xs" style={{ color: 'var(--text-secondary)' }}>
          Through
          <input
            id="analytics-end-date"
            type="date"
            required
            min={startDate}
            value={endDate}
            onChange={(event) => setEndDate(event.target.value)}
            className="rounded-card border bg-transparent px-3 py-2 text-sm"
            style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
          />
        </label>
        <button
          type="submit"
          className="rounded-card border px-4 py-2 text-sm"
          style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
        >
          Apply dates
        </button>
      </form>
      {error && <p className="mt-2 text-sm" role="alert" style={{ color: 'var(--status-high)' }}>{error}</p>}
    </Panel>
  )
}