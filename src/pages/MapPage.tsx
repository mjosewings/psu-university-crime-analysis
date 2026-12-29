import { useMemo } from 'react'
import { useCampusAnalytics } from '../hooks/useAnalytics'
import { useCampuses } from '../hooks/useCampuses'
import { useTheme } from '../theme/ThemeProvider'
import { CampusMap, type MapPoint } from '../components/map/CampusMap'
import { CAMPUS_COORDS } from '../data/campusLocations'
import { Panel, SectionLabel } from '../components/layout/Panel'
import { LoadingState } from '../components/feedback/LoadingState'
import type { DateRange } from '../types/api'

export function MapPage({ campus, dateRange }: { campus: string; dateRange: DateRange }) {
  const campuses = useCampuses()
  const campusId = campus === 'All campuses'
    ? undefined
    : campuses.data?.data.find((item) => item.campus_name === campus)?.campus_id
  const campusLoading = campus !== 'All campuses' && campuses.data === null && campuses.error === null
  const campusUnavailable = campus !== 'All campuses' && (
    campuses.error !== null || (campuses.data !== null && campusId === undefined)
  )
  const analytics = useCampusAnalytics({ campus_id: campusId, ...dateRange })
  const { theme } = useTheme()
  const campusData = analytics.data ?? []

  const points: MapPoint[] = useMemo(
    () =>
      campusData
        .filter((item) => CAMPUS_COORDS[item.campus_name])
        .map((c) => ({
          name: c.campus_name,
          lat: CAMPUS_COORDS[c.campus_name].lat,
          lng: CAMPUS_COORDS[c.campus_name].lng,
          count: c.incident_count,
        })),
    [campusData],
  )

  return (
    <div className="p-4 flex flex-col gap-6 sm:p-6">
      <Panel>
        <SectionLabel>Incidents by campus · reported date with occurrence-date fallback</SectionLabel>
        {campusLoading || analytics.loading ? (
          <LoadingState label="Loading campus map data" />
        ) : campusUnavailable ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            {campuses.error ? `Couldn't load campus filters: ${campuses.error.message}` : 'The selected campus is unavailable.'}{' '}
            {campuses.error && <button type="button" className="underline" onClick={campuses.refresh}>Retry</button>}
          </p>
        ) : analytics.error ? (
          <p className="py-6 text-center text-sm" role="alert" style={{ color: 'var(--status-high)' }}>
            Couldn't load campus map data: {analytics.error.message}{' '}
            <button type="button" className="underline" onClick={analytics.refresh}>Retry</button>
          </p>
        ) : campusData.length === 0 ? (
          <p className="py-6 text-center text-sm" style={{ color: 'var(--text-muted)' }}>No campus totals in this date range.</p>
        ) : points.length === 0 ? (
          <p className="py-6 text-center text-sm" style={{ color: 'var(--text-muted)' }}>
            No campuses in these results have configured map coordinates.
          </p>
        ) : (
          <>
            <CampusMap points={points} theme={theme} />
            <p className="text-xs mt-3" style={{ color: 'var(--text-muted)' }}>
              Marker size reflects incident volume. Pins mark approximate campus centers, not exact incident locations.
              Campus aggregate data does not include top incident locations.
            </p>
          </>
        )}
      </Panel>

      {!campusLoading && !campusUnavailable && !analytics.loading && !analytics.error && campusData.length > 0 && (
        <div className="grid grid-cols-2 md:grid-cols-3 gap-3">
          {campusData.map((item) => (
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
