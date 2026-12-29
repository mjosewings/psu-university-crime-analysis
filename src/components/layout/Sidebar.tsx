import { LayoutGrid, Building2, ListTree, Clock3, MapPin, type LucideIcon } from 'lucide-react'

export type PageId = 'overview' | 'campuses' | 'offenses' | 'timeline' | 'map'

interface NavItem {
  id: PageId
  label: string
  icon: LucideIcon
}

const NAV_ITEMS: NavItem[] = [
  { id: 'overview', label: 'Overview', icon: LayoutGrid },
  { id: 'campuses', label: 'Campuses', icon: Building2 },
  { id: 'offenses', label: 'Offense types', icon: ListTree },
  { id: 'timeline', label: 'Timeline', icon: Clock3 },
  { id: 'map', label: 'Map', icon: MapPin },
]

interface SidebarProps {
  active: PageId
  onSelect: (page: PageId) => void
}

export function Sidebar({ active, onSelect }: SidebarProps) {
  return (
    <aside className="hidden md:flex w-56 shrink-0 flex-col gap-1 border-r px-3 py-6"
      style={{ borderColor: 'var(--border-hairline)' }}>
      <div className="px-3 pb-6">
        <p className="font-display text-lg leading-tight" style={{ color: 'var(--text-primary)' }}>
          Campus safety
        </p>
        <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>
          Independent student project
        </p>
      </div>
      {NAV_ITEMS.map(({ id, label, icon: Icon }) => {
        const isActive = id === active
        return (
          <button
            key={id}
            onClick={() => onSelect(id)}
            aria-current={isActive ? 'page' : undefined}
            className="flex items-center gap-3 rounded-card px-3 py-2 text-sm text-left transition-colors"
            style={{
              color: isActive ? 'var(--text-primary)' : 'var(--text-secondary)',
              background: isActive ? 'var(--surface-sunken)' : 'transparent',
              fontWeight: isActive ? 500 : 400,
            }}
          >
            <Icon size={17} strokeWidth={1.75} />
            {label}
          </button>
        )
      })}
    </aside>
  )
}
