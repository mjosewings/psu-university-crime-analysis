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
    <aside className="border-b" style={{ borderColor: 'var(--border-header)', background: 'var(--surface-header)' }}>
      <div className="mx-auto flex w-full max-w-[1440px] flex-col gap-4 px-4 py-4 sm:px-6 lg:flex-row lg:items-center lg:justify-between lg:gap-8">
        <div className="flex items-center gap-3">
          <img
            src={psuMark}
            alt="Penn State mark"
            className="h-10 w-auto"
          />
          <div>
            <p className="font-display text-xl leading-tight" style={{ color: 'var(--text-header)' }}>
              Campus safety
            </p>
            <p className="mt-1 text-xs" style={{ color: 'var(--text-header-muted)' }}>
              Independent student project
            </p>
          </div>
        </div>
        <nav className="-mx-4 overflow-x-auto sm:-mx-6 lg:mx-0" aria-label="Primary navigation">
          <div className="flex w-max min-w-full gap-1 px-2 sm:px-4 lg:min-w-0 lg:justify-end lg:px-0">
            {NAV_ITEMS.map(({ id, label, icon: Icon }) => {
              const isActive = id === active
              return (
                <button
                  key={id}
                  type="button"
                  onClick={() => onSelect(id)}
                  aria-current={isActive ? 'page' : undefined}
                  className="flex shrink-0 items-center gap-2 rounded px-3 py-2 text-xs transition-colors focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 sm:text-sm"
                  style={{
                    color: isActive ? 'var(--text-header)' : 'var(--text-header-muted)',
                    background: isActive ? 'var(--surface-header-active)' : 'transparent',
                    boxShadow: isActive ? 'inset 0 -2px var(--brand-gold)' : 'none',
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
      </div>
    </aside>
  )
}
