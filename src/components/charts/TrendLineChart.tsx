import { AreaChart, Area, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer } from 'recharts'

interface TrendPoint {
  date: string
  count: number
}

function formatDate(date: string, includeYear = false) {
  const value = new Date(`${date}T00:00:00Z`)
  if (Number.isNaN(value.getTime())) return date

  return new Intl.DateTimeFormat(undefined, {
    month: 'short',
    day: 'numeric',
    ...(includeYear ? { year: 'numeric' as const } : {}),
    timeZone: 'UTC',
  }).format(value)
}

export function TrendLineChart({ data }: { data: TrendPoint[] }) {
  return (
    <ResponsiveContainer width="100%" height={240}>
      <AreaChart data={data} margin={{ top: 12, right: 16, left: 4, bottom: 8 }}>
        <defs>
          <linearGradient id="trendFill" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor="var(--chart-accent)" stopOpacity={0.22} />
            <stop offset="100%" stopColor="var(--chart-accent)" stopOpacity={0.02} />
          </linearGradient>
        </defs>
        <CartesianGrid stroke="var(--chart-grid)" vertical={false} />
        <XAxis
          dataKey="date"
          tick={{ fontSize: 13, fill: 'var(--text-secondary)' }}
          tickFormatter={(date: string) => formatDate(date)}
          interval={Math.max(0, Math.ceil(data.length / 6) - 1)}
          axisLine={{ stroke: 'var(--border-hairline)' }}
          tickLine={false}
        />
        <YAxis
          allowDecimals={false}
          tick={{ fontSize: 13, fill: 'var(--text-secondary)' }}
          axisLine={false}
          tickLine={false}
          width={40}
        />
        <Tooltip
          contentStyle={{
            background: 'var(--surface-card)',
            border: '1px solid var(--border-hairline)',
            borderRadius: 8,
            color: 'var(--text-primary)',
            fontSize: 14,
          }}
          labelStyle={{ color: 'var(--text-secondary)' }}
          itemStyle={{ color: 'var(--text-primary)' }}
          labelFormatter={(label) => formatDate(String(label), true)}
          formatter={(value: number) => [value.toLocaleString(), 'Incidents']}
        />
        <Area
          type="monotone"
          dataKey="count"
          stroke="var(--chart-accent)"
          strokeWidth={3}
          fill="url(#trendFill)"
          dot={false}
          activeDot={{ r: 5, strokeWidth: 2, stroke: 'var(--surface-card)' }}
        />
      </AreaChart>
    </ResponsiveContainer>
  )
}
