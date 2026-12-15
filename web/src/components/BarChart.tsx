import { useState } from 'react'

export interface Bar {
  key: string
  label: string // tooltip heading (e.g. the time)
  value: number
  detail?: string // tooltip second line
  mark?: string // an incident marker shown above the bar
}

/**
 * Small SVG bar chart: thin bars with rounded tops anchored to the baseline,
 * recessive gridlines, one y-axis, and a hover tooltip on every bar (the hit
 * area is the full column, wider than the bar itself).
 */
export function BarChart({ bars, color, height = 160, unit, ariaLabel }: {
  bars: Bar[]
  color: string
  height?: number
  unit: string
  ariaLabel: string
}) {
  const [hover, setHover] = useState<number | null>(null)
  const W = 720
  const pad = { l: 36, r: 8, t: 18, b: 22 }
  const innerW = W - pad.l - pad.r
  const innerH = height - pad.t - pad.b
  const max = Math.max(1, ...bars.map((b) => b.value))
  const nice = niceMax(max)
  const step = innerW / Math.max(1, bars.length)
  const bw = Math.max(1.5, Math.min(14, step - 2)) // 2px gap between bars
  const y = (v: number) => pad.t + innerH - (v / nice) * innerH
  const ticks = [0, nice / 2, nice]
  const labelEvery = Math.ceil(bars.length / 6)

  return (
    <div className="chart">
      <svg viewBox={`0 0 ${W} ${height}`} role="img" aria-label={ariaLabel} onMouseLeave={() => setHover(null)}>
        {ticks.map((t) => (
          <g key={t}>
            <line x1={pad.l} x2={W - pad.r} y1={y(t)} y2={y(t)} className="grid" />
            <text x={pad.l - 6} y={y(t) + 4} className="axis" textAnchor="end">
              {Number.isInteger(t) ? t : t.toFixed(1)}
            </text>
          </g>
        ))}
        {bars.map((b, i) => {
          const x = pad.l + i * step + (step - bw) / 2
          const top = y(b.value)
          const h = pad.t + innerH - top
          return (
            <g key={b.key} onMouseEnter={() => setHover(i)}>
              <rect x={pad.l + i * step} y={pad.t} width={step} height={innerH} fill="transparent" />
              {b.value > 0 && <path d={roundedTop(x, top, bw, h)} fill={color} opacity={hover === null || hover === i ? 1 : 0.45} />}
              {b.mark && <text x={x + bw / 2} y={Math.min(top, pad.t + innerH) - 4} textAnchor="middle" className="mark">{b.mark}</text>}
              {i % labelEvery === 0 && (
                <text x={x + bw / 2} y={height - 6} textAnchor="middle" className="axis">
                  {b.key}
                </text>
              )}
            </g>
          )
        })}
      </svg>
      {hover !== null && bars[hover] && (
        <div className="tooltip chart-tip" style={{ left: `${((pad.l + hover * step + step / 2) / W) * 100}%` }}>
          <b>{bars[hover].label}</b>
          <br />
          {bars[hover].value.toLocaleString()} {unit}
          {bars[hover].detail && (
            <>
              <br />
              <span className="muted">{bars[hover].detail}</span>
            </>
          )}
        </div>
      )}
    </div>
  )
}

function niceMax(v: number) {
  const p = Math.pow(10, Math.floor(Math.log10(v)))
  for (const m of [1, 2, 2.5, 5, 10]) if (m * p >= v) return m * p
  return 10 * p
}

/** A bar whose top corners are rounded (radius ≤ 4) and whose base is square on the axis. */
function roundedTop(x: number, y: number, w: number, h: number) {
  const r = Math.min(4, w / 2, h)
  return `M${x},${y + h} V${y + r} Q${x},${y} ${x + r},${y} H${x + w - r} Q${x + w},${y} ${x + w},${y + r} V${y + h} Z`
}
