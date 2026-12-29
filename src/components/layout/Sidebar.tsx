import { LayoutGrid, Building2, ListTree, Clock3, MapPin, Search, ShieldCheck, type LucideIcon } from 'lucide-react'
import psuMark from '../../../psu-mark.svg'

export type PageId = 'overview' | 'incidents' | 'campuses' | 'offenses' | 'timeline' | 'quality' | 'map'

interface NavItem {
  id: PageId
  label: string
  icon: LucideIcon
}

const NAV_ITEMS: NavItem[] = [
  { id: 'overview', label: 'Overview', icon: LayoutGrid },
  { id: 'incidents', label: 'Incidents', icon: Search },
  { id: 'campuses', label: 'Campuses', icon: Building2 },
  { id: 'offenses', label: 'Offense types', icon: ListTree },
  { id: 'timeline', label: 'Timeline', icon: Clock3 },
  { id: 'quality', label: 'Data quality', icon: ShieldCheck },
  { id: 'map', label: 'Map', icon: MapPin },
]

interface SidebarProps {
  active: PageId
  onSelect: (page: PageId) => void
}

export function Sidebar({ active, onSelect }: SidebarProps) {
  return (
    <>
      <aside className="hidden md:flex w-56 shrink-0 flex-col gap-1 border-r px-3 py-6"
        style={{ borderColor: 'var(--border-header)', background: 'var(--surface-header)' }}>
        <div className="px-3 pb-6">
          <img
            src={psuMark}
            alt="Penn State mark"
            className="mb-4 h-auto w-full max-w-[174px]"
            style={{ filter: 'brightness(0) invert(1)' }}
          />
          <p className="font-display text-lg leading-tight" style={{ color: 'var(--text-header)' }}>
            Campus safety
          </p>
          <p className="text-xs mt-1" style={{ color: 'var(--text-header-muted)' }}>
            Independent student project
          </p>
        </div>
        {NAV_ITEMS.map(({ id, label, icon: Icon }) => {
          const isActive = id === active
          return (
            <button
              key={id}
              type="button"
              onClick={() => onSelect(id)}
              aria-current={isActive ? 'page' : undefined}
              className="flex items-center gap-3 rounded-card px-3 py-2 text-sm text-left transition-colors focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2"
              style={{
                color: isActive ? 'var(--text-header)' : 'var(--text-header-muted)',
                background: isActive ? 'var(--surface-header-active)' : 'transparent',
                fontWeight: isActive ? 500 : 400,
              }}
            >
              <Icon size={17} strokeWidth={1.75} />
              {label}
            </button>
          )
        })}
      </aside>
      <nav className="md:hidden overflow-x-auto border-b" aria-label="Primary navigation" style={{ borderColor: 'var(--border-header)', background: 'var(--surface-header)' }}>
        <div className="flex w-max min-w-full gap-1 px-2 py-2">
          {NAV_ITEMS.map(({ id, label, icon: Icon }) => {
            const isActive = id === active
            return (
              <button
                key={id}
                type="button"
                onClick={() => onSelect(id)}
                aria-current={isActive ? 'page' : undefined}
                className="flex shrink-0 items-center gap-2 rounded-card px-3 py-2 text-xs focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2"
                style={{
                  color: isActive ? 'var(--text-header)' : 'var(--text-header-muted)',
                  background: isActive ? 'var(--surface-header-active)' : 'transparent',
                  fontWeight: isActive ? 500 : 400,
                }}
              >
                <Icon size={15} strokeWidth={1.75} />
                {label}
              </button>
            )
          })}
        </div>
      </nav>
    </>
  )
}
