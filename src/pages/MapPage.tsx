import { useMemo } from 'react'
import { useIncidents } from '../hooks/useIncidents'
import { useTheme } from '../theme/ThemeProvider'
import { CampusMap, type MapPoint } from '../components/map/CampusMap'
import { CAMPUS_COORDS } from '../data/campusLocations'
import { Panel, SectionLabel } from '../components/layout/Panel'

export function MapPage() {
  const { loading, error, filtered, byCampus } = useIncidents('All campuses', 30)
  const { theme } = useTheme()

  const topLocationByCampus = useMemo(() => {
    const counts = new Map<string, Map<string, number>>()
    filtered.forEach((i) => {
      if (!counts.has(i.campus)) counts.set(i.campus, new Map())
      const m = counts.get(i.campus)!
      m.set(i.location, (m.get(i.location) ?? 0) + 1)
    })
    const result: Record<string, string> = {}
    counts.forEach((locCounts, campus) => {
      let top = '—'
      let topCount = 0
      locCounts.forEach((count, loc) => {
        if (count > topCount) {
          top = loc
          topCount = count
        }
      })
      result[campus] = top
    })
    return result
  }, [filtered])

  const points: MapPoint[] = useMemo(
    () =>
      byCampus
        .filter((c) => CAMPUS_COORDS[c.name])
        .map((c) => ({
          name: c.name,
          lat: CAMPUS_COORDS[c.name].lat,
          lng: CAMPUS_COORDS[c.name].lng,
          count: c.count,
          topLocation: topLocationByCampus[c.name] ?? '—',
        })),
    [byCampus, topLocationByCampus],
  )

  if (loading) {
    return <p className="p-6 text-sm" style={{ color: 'var(--text-muted)' }}>Loading incident data…</p>
  }
  if (error) {
    return <p className="p-6 text-sm" style={{ color: 'var(--status-high)' }}>Couldn't load data: {error}</p>
  }

  return (
    <div className="p-6 flex flex-col gap-6">
      <Panel>
        <SectionLabel>Incidents by campus, last 30 days</SectionLabel>
        <CampusMap points={points} theme={theme} />
        <p className="text-xs mt-3" style={{ color: 'var(--text-muted)' }}>
          Marker size reflects incident volume. Click a marker for details. Pins mark approximate
          campus centers, not exact incident locations.
        </p>
      </Panel>

      <div className="grid grid-cols-2 md:grid-cols-3 gap-3">
        {byCampus.map((c) => (
          <Panel key={c.name}>
            <p className="text-sm" style={{ color: 'var(--text-primary)' }}>{c.name}</p>
            <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>
              Most-reported location: {topLocationByCampus[c.name] ?? '—'}
            </p>
          </Panel>
        ))}
      </div>
    </div>
  )
}
