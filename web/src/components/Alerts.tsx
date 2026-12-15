import { useState } from 'react'
import type { Detection, Kind } from '../lib/api'
import { KIND, ago, why } from '../lib/format'

/** The incident feed. New/updated alerts slide in at the top. */
export function Alerts({ alerts, onPick, now }: { alerts: Detection[]; onPick: (t: string) => void; now: number }) {
  const [filter, setFilter] = useState<Kind | 'all'>('all')
  const shown = alerts.filter((a) => filter === 'all' || a.kind === filter)
  return (
    <section className="panel alerts" aria-labelledby="alerts-h">
      <header className="panel-h">
        <h2 id="alerts-h">Alerts</h2>
        <div className="chips" role="tablist" aria-label="Filter alerts">
          {(['all', 'spike', 'edit_war', 'vandalism'] as const).map((k) => (
            <button key={k} role="tab" aria-selected={filter === k} className={`chip${filter === k ? ' on' : ''}`} onClick={() => setFilter(k)}>
              {k === 'all' ? 'All' : `${KIND[k].icon} ${KIND[k].label}`}
            </button>
          ))}
        </div>
      </header>
      {shown.length === 0 ? (
        <p className="empty">
          No {filter === 'all' ? '' : KIND[filter].label.toLowerCase() + ' '}alerts yet. They're rare on purpose: the detector waits for several
          different people to pile onto one article.
        </p>
      ) : (
        <ul className="alert-list">
          {shown.map((a) => {
            const k = KIND[a.kind]
            const when = a.at ?? a.last_at ?? a.started_at
            return (
              <li key={a.alert_id} className={`alert ${k.cls}`}>
                <button onClick={() => onPick(a.title)}>
                  <span className={`badge ${k.cls}`}>
                    {k.icon} {k.label}
                  </span>
                  <span className="a-title">{a.title}</span>
                  <span className="a-why">{why(a)}</span>
                  <span className="a-meta">
                    {ago(when, now)}
                    {a.z ? ` · z = ${a.z.toFixed(1)}` : ''}
                    {(a.updates ?? 0) > 0 || a.status === 'updated' ? ' · still growing' : ''}
                  </span>
                </button>
              </li>
            )
          })}
        </ul>
      )}
    </section>
  )
}
