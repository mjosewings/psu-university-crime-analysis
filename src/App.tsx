import { useState, Suspense, lazy } from 'react'
import { ThemeProvider } from './theme/ThemeProvider'
import { Sidebar, type PageId } from './components/layout/Sidebar'
import { Topbar } from './components/layout/Topbar'
import { Overview } from './pages/Overview'
import { Campuses } from './pages/Campuses'
import { OffenseTypes } from './pages/OffenseTypes'
import { Timeline } from './pages/Timeline'
import { Incidents } from './pages/Incidents'
import { Quality } from './pages/Quality'
import { useCampuses } from './hooks/useCampuses'
import { DateRangeControls } from './components/filters/DateRangeControls'
import { LoadingState } from './components/feedback/LoadingState'
import type { DateRange } from './types/api'

const MapPage = lazy(() => import('./pages/MapPage').then((m) => ({ default: m.MapPage })))

function initialDateRange(): DateRange {
  const end = new Date()
  const start = new Date(end)
  start.setUTCDate(start.getUTCDate() - 29)
  return {
    start_date: start.toISOString().slice(0, 10),
    end_date: end.toISOString().slice(0, 10),
  }
}

const PAGE_TITLES: Record<PageId, { title: string; subtitle: string }> = {
  overview: { title: 'Campus safety overview', subtitle: 'An independent view of incidents reported in Penn State’s public daily crime log' },
  incidents: { title: 'Daily crime log', subtitle: 'Search and review publicly reported incidents across Penn State campuses' },
  campuses: { title: 'Campuses', subtitle: 'Date-filtered incident comparisons across campuses' },
  offenses: { title: 'Offense types', subtitle: 'Offense counts and incident share for the current filters' },
  timeline: { title: 'Timeline', subtitle: 'Date-filtered incident trends and recent reported records' },
  quality: { title: 'Data quality', subtitle: 'Quarantine review, validation issues, and ingestion history' },
  map: { title: 'Map', subtitle: 'Geographic view of incidents by campus' },
}

export default function App() {
  const [campus, setCampus] = useState('All campuses')
  const [page, setPage] = useState<PageId>('overview')
  const [dateRange, setDateRange] = useState<DateRange>(initialDateRange)
  const campuses = useCampuses()
  const campusNames = campuses.data?.data.map((item) => item.campus_name) ?? []
  const showDateRange = page === 'campuses' || page === 'offenses' || page === 'timeline' || page === 'map'

  return (
    <ThemeProvider>
      <div className="min-h-screen flex flex-col" style={{ background: 'var(--surface-page)' }}>
        <Sidebar active={page} onSelect={setPage} />
        <div className="flex-1 flex flex-col min-w-0">
          <Topbar
            campuses={campusNames}
            campus={campus}
            onCampusChange={setCampus}
            title={PAGE_TITLES[page].title}
            subtitle={PAGE_TITLES[page].subtitle}
          />
          {showDateRange && (
            <div className="px-4 pt-3 sm:px-6 sm:pt-4">
              <DateRangeControls value={dateRange} onApply={setDateRange} />
            </div>
          )}
          {page === 'overview' && <Overview campus={campus} />}
          {page === 'incidents' && <Incidents campus={campus} />}
          {page === 'campuses' && <Campuses campus={campus} dateRange={dateRange} />}
          {page === 'offenses' && <OffenseTypes campus={campus} dateRange={dateRange} />}
          {page === 'timeline' && <Timeline campus={campus} dateRange={dateRange} />}
          {page === 'quality' && <Quality />}
          {page === 'map' && (
            <Suspense
              fallback={
                <div className="p-4 sm:p-6"><LoadingState label="Loading map" /></div>
              }
            >
              <MapPage campus={campus} dateRange={dateRange} />
            </Suspense>
          )}
        </div>
      </div>
    </ThemeProvider>
  )
}
