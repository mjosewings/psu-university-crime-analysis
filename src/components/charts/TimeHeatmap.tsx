interface TimeHeatmapProps {
  grid: number[][]
  dayNames: string[]
  timeBlocks: string[]
}

export function TimeHeatmap({ grid, dayNames, timeBlocks }: TimeHeatmapProps) {
  const max = Math.max(1, ...grid.flat())

  return (
    <div>
      <div
        className="grid gap-1 text-xs"
        style={{ gridTemplateColumns: `40px repeat(${timeBlocks.length}, 1fr)`, color: 'var(--text-muted)' }}
      >
        <div />
        {timeBlocks.map((t) => (
          <div key={t} className="text-center">
            {t}
          </div>
        ))}
        {dayNames.map((day, dayIdx) => (
          <>
            <div key={`label-${day}`} className="flex items-center" style={{ color: 'var(--text-muted)' }}>
              {day}
            </div>
            {timeBlocks.map((_, blockIdx) => {
              const value = grid[dayIdx]?.[blockIdx] ?? 0
              const alpha = 0.08 + (value / max) * 0.8
              return (
                <div
                  key={`${day}-${blockIdx}`}
                  title={`${value} incident${value === 1 ? '' : 's'}`}
                  className="h-7 rounded-[4px]"
                  style={{ background: `color-mix(in srgb, var(--chart-accent) ${alpha * 100}%, transparent)` }}
                />
              )
            })}
          </>
        ))}
      </div>
      <div className="flex items-center gap-1.5 mt-3 text-xs" style={{ color: 'var(--text-muted)' }}>
        <span>Fewer</span>
        {[0.15, 0.4, 0.65, 0.9].map((a) => (
          <span
            key={a}
            className="h-2.5 w-2.5 rounded-[2px]"
            style={{ background: `color-mix(in srgb, var(--chart-accent) ${a * 100}%, transparent)` }}
          />
        ))}
        <span>More</span>
      </div>
    </div>
  )
}
