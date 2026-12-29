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
    <header className="flex items-center justify-between gap-4 px-6 py-5 border-b"
      style={{ borderColor: 'var(--border-hairline)' }}>
      <div>
        <h1 className="font-display text-2xl" style={{ color: 'var(--text-primary)' }}>
          {title}
        </h1>
        <p className="text-sm mt-0.5" style={{ color: 'var(--text-secondary)' }}>
          {subtitle}
        </p>
      </div>
      <div className="flex items-center gap-3">
        <select
          value={campus}
          onChange={(e) => onCampusChange(e.target.value)}
          className="text-sm rounded-card border px-3 py-2 bg-transparent"
          style={{ borderColor: 'var(--border-hairline)', color: 'var(--text-primary)' }}
        >
          <option>All campuses</option>
          {campuses.map((c) => (
            <option key={c}>{c}</option>
          ))}
        </select>
        <ThemeToggle />
      </div>
    </header>
  )
}
