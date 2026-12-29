import type { IncidentRecord } from '../../types/incident'

function formatTime(iso: string) {
  return new Date(iso).toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
  })
}

export function RecentIncidents({ incidents }: { incidents: IncidentRecord[] }) {
  if (incidents.length === 0) {
    return (
      <p className="text-sm py-6 text-center" style={{ color: 'var(--text-muted)' }}>
        No incidents in this window.
      </p>
    )
  }

  return (
    <div className="flex flex-col">
      {incidents.map((incident) => (
        <div
          key={incident.incident_id}
          className="flex items-start gap-3 py-2.5 border-b last:border-b-0"
          style={{ borderColor: 'var(--border-hairline)' }}
        >
          <span
            className="mt-1.5 h-1.5 w-1.5 rounded-full shrink-0"
            style={{ background: 'var(--chart-accent)' }}
          />
          <div className="min-w-0 flex-1">
            <p className="text-sm truncate" style={{ color: 'var(--text-primary)' }}>
              {incident.nature_of_incident || incident.offenses.join(', ') || incident.incident_number || 'Incident'}
            </p>
            <p className="text-xs truncate" style={{ color: 'var(--text-secondary)' }}>
              {incident.location || 'Location unavailable'} &middot; {incident.campus_name || 'Campus unavailable'}
            </p>
          </div>
          <span className="font-mono text-[11px] whitespace-nowrap pt-0.5" style={{ color: 'var(--text-muted)' }}>
            {incident.reported_at ? formatTime(incident.reported_at) : 'Date unavailable'}
          </span>
        </div>
      ))}
    </div>
  )
}
