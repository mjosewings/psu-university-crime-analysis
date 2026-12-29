import { ThemeToggle } from './ThemeToggle'
import psuMark from '../../../psu-mark.svg'

interface TopbarProps {
  campuses: string[]
  campus: string
  onCampusChange: (campus: string) => void
  title: string
  subtitle: string
}

export function Topbar({ campuses, campus, onCampusChange, title, subtitle }: TopbarProps) {
  return (
    <header className="flex flex-col gap-3 px-4 py-4 border-b sm:flex-row sm:items-center sm:justify-between sm:px-6 sm:py-5"
      style={{ borderColor: 'var(--border-header)', background: 'var(--surface-header)' }}>
      <div className="flex min-w-0 items-center gap-3">
        <img
          src={psuMark}
          alt="Penn State mark"
          className="h-8 w-auto shrink-0 sm:hidden"
          style={{ filter: 'brightness(0) invert(1)' }}
        />
        <div className="min-w-0">
          <h1 className="font-display text-xl sm:text-2xl" style={{ color: 'var(--text-header)' }}>
            {title}
          </h1>
          <p className="text-sm mt-0.5" style={{ color: 'var(--text-header-muted)' }}>
            {subtitle}
          </p>
        </div>
      </div>
      <div className="flex items-center gap-3 self-start sm:self-auto">
        <label className="sr-only" htmlFor="campus-filter">Campus filter</label>
        <select
          id="campus-filter"
          value={campus}
          onChange={(e) => onCampusChange(e.target.value)}
          aria-label="Filter by campus"
          className="text-sm rounded-card border px-3 py-2 bg-transparent"
          style={{ borderColor: 'var(--border-header)', color: 'var(--text-header)' }}
        >
          <option value="All campuses">All campuses</option>
          {campuses.map((c) => (
            <option key={c} value={c}>{c}</option>
          ))}
        </select>
        <ThemeToggle />
      </div>
    </header>
  )
}
