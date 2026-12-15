import { useEffect, useRef } from 'react'
import type { LiveEdit } from '../lib/api'

/**
 * The live "pulse": every Wikipedia edit becomes a dot that enters on the right
 * and drifts left over 60 seconds. Height = how much text was added (up) or
 * removed (down), on a log scale so a 50,000-byte blanking doesn't flatten
 * everything else. Drawn on <canvas>: hundreds of moving dots at 60 fps would
 * be too many DOM/SVG nodes.
 */

const WINDOW_MS = 60_000
const COLORS = { human: '#338ced', bot: '#6b7280', revert: '#e76624' }

interface Dot {
  e: LiveEdit
  born: number
  jitter: number
  hot: boolean
}

export function Pulse({ subscribe, hotTitles, onPick }: {
  subscribe: (fn: (e: LiveEdit) => void) => () => void
  hotTitles: Set<string>
  onPick: (title: string) => void
}) {
  const canvas = useRef<HTMLCanvasElement>(null)
  const dots = useRef<Dot[]>([])
  const hot = useRef(hotTitles)
  const hover = useRef<{ x: number; y: number } | null>(null)
  const tip = useRef<HTMLDivElement>(null)
  hot.current = hotTitles

  useEffect(
    () =>
      subscribe((e) => {
        dots.current.push({ e, born: performance.now(), jitter: Math.random() * 2 - 1, hot: hot.current.has(e.title) })
        if (dots.current.length > 1500) dots.current.splice(0, dots.current.length - 1500)
      }),
    [subscribe],
  )

  useEffect(() => {
    const c = canvas.current!
    const ctx = c.getContext('2d')!
    let raf = 0
    const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches

    const yOf = (delta: number, h: number) => {
      const mid = h / 2
      const mag = Math.log10(1 + Math.abs(delta)) / Math.log10(1 + 20000) // 0..1
      return mid - Math.sign(delta) * Math.min(1, mag) * (mid - 14)
    }

    const draw = () => {
      const dpr = window.devicePixelRatio || 1
      const w = c.clientWidth
      const h = c.clientHeight
      if (c.width !== w * dpr || c.height !== h * dpr) {
        c.width = w * dpr
        c.height = h * dpr
      }
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
      ctx.clearRect(0, 0, w, h)

      // recessive guides: zero line and 15 s ticks
      ctx.strokeStyle = 'rgba(255,255,255,0.08)'
      ctx.lineWidth = 1
      ctx.beginPath()
      ctx.moveTo(0, h / 2)
      ctx.lineTo(w, h / 2)
      for (let s = 15; s < 60; s += 15) {
        const x = w - (s / 60) * w
        ctx.moveTo(x, h / 2 - 4)
        ctx.lineTo(x, h / 2 + 4)
      }
      ctx.stroke()
      ctx.fillStyle = 'rgba(255,255,255,0.35)'
      ctx.font = '11px ui-sans-serif, system-ui'
      ctx.fillText('added ↑', 8, 14)
      ctx.fillText('removed ↓', 8, h - 6)
      ctx.textAlign = 'right'
      ctx.fillText('now', w - 6, h / 2 - 8)
      ctx.fillText('60 s ago', 64, h / 2 - 8)
      ctx.textAlign = 'left'

      const now = performance.now()
      dots.current = dots.current.filter((d) => now - d.born < WINDOW_MS)
      let nearest: { d: Dot; x: number; y: number; dist: number } | null = null
      for (const d of dots.current) {
        const age = (now - d.born) / WINDOW_MS
        const x = w - age * w
        const y = yOf(d.e.delta, h) + d.jitter * 4
        const r = d.e.new ? 5 : d.hot ? 4.5 : 3.2
        const color = d.e.revert ? COLORS.revert : d.e.bot ? COLORS.bot : COLORS.human
        const alpha = 1 - age * 0.75
        // entry flash: fresh dots glow for ~1.2 s
        const fresh = Math.max(0, 1 - (now - d.born) / 1200)
        if ((fresh > 0 && !reduceMotion) || d.hot) {
          ctx.beginPath()
          ctx.arc(x, y, r + 6 * Math.max(fresh, d.hot ? 0.5 : 0), 0, Math.PI * 2)
          ctx.fillStyle = hexA(color, 0.18 * alpha)
          ctx.fill()
        }
        ctx.beginPath()
        ctx.arc(x, y, r, 0, Math.PI * 2)
        if (d.e.new) {
          ctx.strokeStyle = hexA(color, alpha)
          ctx.lineWidth = 2
          ctx.stroke()
        } else {
          ctx.fillStyle = hexA(color, alpha)
          ctx.fill()
        }
        if (hover.current) {
          const dist = Math.hypot(hover.current.x - x, hover.current.y - y)
          if (dist < 12 && (!nearest || dist < nearest.dist)) nearest = { d, x, y, dist }
        }
      }

      const t = tip.current
      if (t) {
        if (nearest) {
          const e = nearest.d.e
          t.style.display = 'block'
          t.style.left = `${Math.min(nearest.x, w - 240)}px`
          t.style.top = `${Math.max(0, nearest.y - 64)}px`
          t.innerHTML = `<b>${escapeHtml(e.title)}</b><br>${escapeHtml(e.user)}${e.bot ? ' (bot)' : ''} · ${
            e.delta >= 0 ? '+' : ''
          }${e.delta.toLocaleString()} bytes${e.revert ? ' · revert' : ''}${e.new ? ' · new page' : ''}`
          c.style.cursor = 'pointer'
          c.dataset.pick = e.title
        } else {
          t.style.display = 'none'
          c.style.cursor = 'default'
          delete c.dataset.pick
        }
      }
      raf = requestAnimationFrame(draw)
    }
    raf = requestAnimationFrame(draw)
    return () => cancelAnimationFrame(raf)
  }, [])

  return (
    <div className="pulse-wrap">
      <canvas
        ref={canvas}
        className="pulse"
        role="img"
        aria-label="Live chart of Wikipedia edits over the last 60 seconds"
        onMouseMove={(ev) => {
          const r = ev.currentTarget.getBoundingClientRect()
          hover.current = { x: ev.clientX - r.left, y: ev.clientY - r.top }
        }}
        onMouseLeave={() => (hover.current = null)}
        onClick={(ev) => {
          const title = ev.currentTarget.dataset.pick
          if (title) onPick(title)
        }}
      />
      <div ref={tip} className="tooltip" style={{ display: 'none' }} />
      <div className="legend">
        <span><i className="dot" style={{ background: COLORS.human }} /> person</span>
        <span><i className="dot" style={{ background: COLORS.bot }} /> bot</span>
        <span><i className="dot" style={{ background: COLORS.revert }} /> revert</span>
        <span><i className="dot ring" style={{ borderColor: COLORS.human }} /> new page</span>
        <span><i className="dot glow" style={{ background: COLORS.human }} /> trending article</span>
      </div>
    </div>
  )
}

function hexA(hex: string, a: number) {
  const n = parseInt(hex.slice(1), 16)
  return `rgba(${n >> 16},${(n >> 8) & 255},${n & 255},${a.toFixed(3)})`
}

function escapeHtml(s: string) {
  return s.replace(/[&<>"']/g, (ch) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[ch]!)
}
