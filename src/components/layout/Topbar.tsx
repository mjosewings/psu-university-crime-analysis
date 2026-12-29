import { ThemeToggle } from './ThemeToggle'

interface TopbarProps {
  campuses: string[]
  campus: string
  onCampusChange: (campus: string) => void
  title: string
  subtitle: string
}

export function Topbar({ campuses, campus, onCampusChange, title, subtitle }: TopbarProps) {
  return (
    <header className="border-b" style={{ borderColor: 'var(--border-hairline)', background: 'var(--surface-card)' }}>
      <div className="mx-auto flex w-full max-w-[1440px] flex-col gap-4 px-4 py-6 sm:px-6 md:flex-row md:items-center md:justify-between">
        <div className="min-w-0 border-l-4 pl-4" style={{ borderColor: 'var(--brand-gold)' }}>
          <h1 className="font-display text-3xl leading-tight sm:text-4xl" style={{ color: 'var(--text-primary)' }}>
            {title}
          </h1>
          <p className="mt-1 text-sm" style={{ color: 'var(--text-secondary)' }}>
            {subtitle}
          </p>
        </div>
        <div className="flex items-center gap-3 self-start md:self-auto">
          <label className="sr-only" htmlFor="campus-filter">Campus filter</label>
          <select
            id="campus-filter"
            value={campus}
            onChange={(e) => onCampusChange(e.target.value)}
            aria-label="Filter by campus"
            className="min-w-[10rem] rounded border bg-transparent px-3 py-2 text-sm"
            style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
          >
            <option value="All campuses">All campuses</option>
            {campuses.map((c) => (
              <option key={c} value={c}>{c}</option>
            ))}
          </select>
          <ThemeToggle />
        </div>
      </div>
    </header>
  )
}
