import { BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, LabelList } from 'recharts'

interface OffensePoint {
  offense: string
  count: number
}

function formatOffenseLabel(label: string) {
  return label.length > 22 ? `${label.slice(0, 21)}…` : label
}

export function OffenseBarChart({ data }: { data: OffensePoint[] }) {
  const maxCount = Math.max(0, ...data.map((point) => point.count))
  const xAxisMax = Math.max(1, Math.ceil(maxCount * 1.2))

  return (
    <ResponsiveContainer width="100%" height={Math.max(200, data.length * 36)}>
      <BarChart data={data} layout="vertical" margin={{ top: 8, right: 44, left: 4, bottom: 4 }}>
        <CartesianGrid stroke="var(--chart-grid)" horizontal={false} />
        <XAxis
          type="number"
          domain={[0, xAxisMax]}
          allowDecimals={false}
          tick={{ fontSize: 13, fill: 'var(--text-secondary)' }}
          axisLine={false}
          tickLine={false}
        />
        <YAxis
          type="category"
          dataKey="offense"
          width={152}
          interval={0}
          tick={{ fontSize: 13, fill: 'var(--text-secondary)' }}
          tickFormatter={formatOffenseLabel}
          axisLine={false}
          tickLine={false}
        />
        <Tooltip
          cursor={{ fill: 'var(--surface-sunken)' }}
          contentStyle={{
            background: 'var(--surface-card)',
            border: '1px solid var(--border-hairline)',
            borderRadius: 8,
            color: 'var(--text-primary)',
            fontSize: 14,
          }}
          labelStyle={{ color: 'var(--text-secondary)' }}
          itemStyle={{ color: 'var(--text-primary)' }}
        />
        <Bar dataKey="count" radius={[0, 4, 4, 0]} barSize={20} minPointSize={2} fill="var(--chart-accent)">
          <LabelList
            dataKey="count"
            position="right"
            fill="var(--text-primary)"
            fontSize={13}
            formatter={(value: number) => value.toLocaleString()}
          />
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  )
}
