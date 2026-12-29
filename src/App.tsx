import { useState, Suspense, lazy } from 'react'
import { ThemeProvider } from './theme/ThemeProvider'
import { Sidebar, type PageId } from './components/layout/Sidebar'
import { Topbar } from './components/layout/Topbar'
import { Overview } from './pages/Overview'
import { Campuses } from './pages/Campuses'
import { OffenseTypes } from './pages/OffenseTypes'
import { Timeline } from './pages/Timeline'

const MapPage = lazy(() => import('./pages/MapPage').then((m) => ({ default: m.MapPage })))

const CAMPUS_LIST = ['University Park', 'Abington', 'Berks', 'Behrend', 'Harrisburg', 'Altoona']

const PAGE_TITLES: Record<PageId, { title: string; subtitle: string }> = {
  overview: { title: 'Campus safety overview', subtitle: 'Sourced from the public daily crime log, scraped and refreshed daily' },
  campuses: { title: 'Campuses', subtitle: 'Comparing incident volume and top offenses across campuses' },
  offenses: { title: 'Offense types', subtitle: 'Breakdown of reported offenses and their share of total incidents' },
  timeline: { title: 'Timeline', subtitle: 'Longer-range trend, time-of-day patterns, and the full incident log' },
  map: { title: 'Map', subtitle: 'Geographic view of incidents by campus' },
}

export default function App() {
  const [campus, setCampus] = useState('All campuses')
  const [page, setPage] = useState<PageId>('overview')

  return (
    <ThemeProvider>
      <div className="min-h-screen flex" style={{ background: 'var(--surface-page)' }}>
        <Sidebar active={page} onSelect={setPage} />
        <div className="flex-1 flex flex-col min-w-0">
          <Topbar
            campuses={CAMPUS_LIST}
            campus={campus}
            onCampusChange={setCampus}
            title={PAGE_TITLES[page].title}
            subtitle={PAGE_TITLES[page].subtitle}
          />
          {page === 'overview' && <Overview campus={campus} />}
          {page === 'campuses' && <Campuses />}
          {page === 'offenses' && <OffenseTypes campus={campus} />}
          {page === 'timeline' && <Timeline campus={campus} />}
          {page === 'map' && (
            <Suspense
              fallback={
                <p className="p-6 text-sm" style={{ color: 'var(--text-muted)' }}>
                  Loading map…
                </p>
              }
            >
              <MapPage />
            </Suspense>
          )}
        </div>
      </div>
    </ThemeProvider>
  )
}
