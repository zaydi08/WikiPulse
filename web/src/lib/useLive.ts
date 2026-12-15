import { useCallback, useEffect, useRef, useState } from 'react'
import type { Detection, LiveEdit, TrendingSnapshot } from './api'

export type ConnState = 'connecting' | 'live' | 'reconnecting'

export interface LiveState {
  conn: ConnState
  trending: TrendingSnapshot | null
  edits: LiveEdit[] // newest first, capped
  alerts: Detection[] // newest first, merged by alert_id
  editsPerMin: number // human + bot, measured in the browser over the last 60 s
  lastEventAt: number | null
}

const MAX_EDITS = 200
const MAX_ALERTS = 60

/**
 * Subscribes to /api/v1/stream (Server-Sent Events). The browser's EventSource
 * reconnects by itself; we only track state. Edits are batched into one React
 * update per animation frame so a burst of 50 edits doesn't cause 50 re-renders.
 */
export function useLive(seedAlerts: Detection[]): LiveState & { onEdit: (fn: (e: LiveEdit) => void) => () => void } {
  const [conn, setConn] = useState<ConnState>('connecting')
  const [trending, setTrending] = useState<TrendingSnapshot | null>(null)
  const [edits, setEdits] = useState<LiveEdit[]>([])
  const [alerts, setAlerts] = useState<Detection[]>([])
  const [editsPerMin, setEpm] = useState(0)
  const [lastEventAt, setLast] = useState<number | null>(null)

  const pending = useRef<LiveEdit[]>([])
  const times = useRef<number[]>([])
  const listeners = useRef(new Set<(e: LiveEdit) => void>())

  // Seed the alert list from REST history once it arrives.
  useEffect(() => {
    if (seedAlerts.length) setAlerts((cur) => mergeAlerts(cur, seedAlerts))
  }, [seedAlerts])

  useEffect(() => {
    const es = new EventSource('/api/v1/stream')
    let raf = 0
    const flush = () => {
      raf = 0
      const batch = pending.current
      pending.current = []
      if (batch.length) setEdits((cur) => [...batch.reverse(), ...cur].slice(0, MAX_EDITS))
    }
    es.onopen = () => setConn('live')
    es.onerror = () => setConn('reconnecting')
    es.addEventListener('trending', (ev) => {
      setTrending(JSON.parse((ev as MessageEvent).data))
      setLast(Date.now())
    })
    es.addEventListener('detection', (ev) => {
      const d: Detection = JSON.parse((ev as MessageEvent).data)
      setAlerts((cur) => mergeAlerts(cur, [d]))
      setLast(Date.now())
    })
    es.addEventListener('edit', (ev) => {
      const e: LiveEdit = JSON.parse((ev as MessageEvent).data)
      pending.current.push(e)
      times.current.push(Date.now())
      listeners.current.forEach((fn) => fn(e))
      if (!raf) raf = requestAnimationFrame(flush)
      setLast(Date.now())
    })
    const tick = setInterval(() => {
      const cutoff = Date.now() - 60_000
      times.current = times.current.filter((t) => t > cutoff)
      setEpm(times.current.length)
    }, 1000)
    return () => {
      es.close()
      clearInterval(tick)
      if (raf) cancelAnimationFrame(raf)
    }
  }, [])

  // Stable identity, so components that subscribe don't resubscribe every render.
  const onEdit = useCallback((fn: (e: LiveEdit) => void) => {
    listeners.current.add(fn)
    return () => {
      listeners.current.delete(fn)
    }
  }, [])

  return { conn, trending, edits, alerts, editsPerMin, lastEventAt, onEdit }
}

/** Newest version of each alert wins; list sorted by most recent activity. */
function mergeAlerts(cur: Detection[], incoming: Detection[]): Detection[] {
  const byId = new Map(cur.map((d) => [d.alert_id, d]))
  for (const d of incoming) {
    const prev = byId.get(d.alert_id)
    const ts = (x: Detection) => Date.parse(x.at ?? x.last_at ?? x.started_at)
    if (!prev || ts(d) >= ts(prev)) byId.set(d.alert_id, { ...prev, ...d })
  }
  return [...byId.values()]
    .sort((a, b) => Date.parse(b.at ?? b.last_at ?? b.started_at) - Date.parse(a.at ?? a.last_at ?? a.started_at))
    .slice(0, MAX_ALERTS)
}
