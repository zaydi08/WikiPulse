import { useEffect, useMemo, useState } from 'react'
import { api, wikiUrl, type ArticleData, type LiveEdit } from '../lib/api'
import { KIND, ago, fmt, why } from '../lib/format'
import { BarChart, type Bar } from './BarChart'

const RANGES = [
  { hours: 1, bin: 1, label: '1 h' },
  { hours: 6, bin: 5, label: '6 h' },
  { hours: 24, bin: 15, label: '24 h' },
]

/** Slide-over panel for one article: activity chart, pageviews, incidents, latest edits. Updates live. */
export function ArticleView({ title, onClose, subscribe, now }: {
  title: string
  onClose: () => void
  subscribe: (fn: (e: LiveEdit) => void) => () => void
  now: number
}) {
  const [range, setRange] = useState(RANGES[1])
  const [data, setData] = useState<ArticleData | null>(null)
  const [err, setErr] = useState<string | null>(null)
  const [live, setLive] = useState<LiveEdit[]>([])

  useEffect(() => {
    let alive = true
    setData(null)
    setErr(null)
    setLive([])
    api.article(title, range.hours).then((d) => alive && setData(d)).catch((e) => alive && setErr(String(e.message ?? e)))
    return () => {
      alive = false
    }
  }, [title, range])

  // Live: append this article's new edits as they stream in.
  useEffect(() => subscribe((e) => e.title === title && setLive((cur) => [e, ...cur].slice(0, 50))), [subscribe, title])

  useEffect(() => {
    const onKey = (ev: KeyboardEvent) => ev.key === 'Escape' && onClose()
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])

  const bars = useMemo(() => (data ? activityBars(data, live, range.hours, range.bin, now) : []), [data, live, range, now])
  const pvBars: Bar[] = (data?.pageviews ?? []).map((p) => ({
    key: p.date.slice(5),
    label: new Date(p.date + 'T00:00:00Z').toLocaleDateString(undefined, { month: 'short', day: 'numeric', timeZone: 'UTC' }),
    value: p.views,
  }))
  const totalHuman = bars.reduce((s, b) => s + b.value, 0)

  return (
    <div className="drawer-backdrop" onClick={onClose}>
      <aside className="drawer" role="dialog" aria-modal="true" aria-label={title} onClick={(e) => e.stopPropagation()}>
        <header className="drawer-h">
          <div>
            <p className="eyebrow">English Wikipedia</p>
            <h2>{title}</h2>
            <a href={wikiUrl(title)} target="_blank" rel="noreferrer" className="link">
              Open on Wikipedia ↗
            </a>
          </div>
          <button className="close" onClick={onClose} aria-label="Close">
            ✕
          </button>
        </header>

        {err && <p className="error">Couldn't load this article: {err}</p>}
        {!data && !err && <p className="empty">Loading…</p>}

        {data && (
          <>
            <section className="drawer-sec">
              <div className="sec-h">
                <h3>
                  Edits by people <span className="muted">· {fmt.format(totalHuman)} in the last {range.label}</span>
                </h3>
                <div className="chips">
                  {RANGES.map((r) => (
                    <button key={r.hours} className={`chip${r === range ? ' on' : ''}`} onClick={() => setRange(r)}>
                      {r.label}
                    </button>
                  ))}
                </div>
              </div>
              <BarChart bars={bars} color="#338ced" unit="edits by people" ariaLabel={`Human edits per ${range.bin} minutes`} />
              <p className="muted small">
                Each bar is {range.bin === 1 ? 'one minute' : `${range.bin} minutes`}. ⚡ ⚔ ⛨ mark when an alert started. Live edits are added as they
                happen.
              </p>
            </section>

            <section className="drawer-sec">
              <h3>
                Readers per day <span className="muted">· last 30 days, from Wikimedia Pageviews</span>
              </h3>
              {pvBars.length ? (
                <BarChart bars={pvBars} color="#00a888" unit="pageviews" height={130} ariaLabel="Daily pageviews, last 30 days" />
              ) : (
                <p className="muted small">{data.pageviews_error ?? 'No pageview data yet (new article or too few readers).'}</p>
              )}
            </section>

            {data.detections.length > 0 && (
              <section className="drawer-sec">
                <h3>Alerts for this article</h3>
                <ul className="mini-alerts">
                  {data.detections.map((d) => (
                    <li key={d.alert_id}>
                      <span className={`badge ${KIND[d.kind].cls}`}>
                        {KIND[d.kind].icon} {KIND[d.kind].label}
                      </span>{' '}
                      {why(d)} <span className="muted">{ago(d.started_at, now)}</span>
                    </li>
                  ))}
                </ul>
              </section>
            )}

            <section className="drawer-sec">
              <h3>Latest edits</h3>
              <table className="edits">
                <thead>
                  <tr>
                    <th>When</th>
                    <th>Who</th>
                    <th className="num">Bytes</th>
                    <th>Summary</th>
                  </tr>
                </thead>
                <tbody>
                  {live.map((e, i) => (
                    <tr key={`live-${i}-${e.t}`} className="fresh">
                      <td>{ago(e.t, now)}</td>
                      <td>{who(e.user, e.bot, e.unregistered)}</td>
                      <td className={`num ${e.delta < 0 ? 'neg' : 'pos'}`}>{signed(e.delta)}</td>
                      <td>{e.revert ? <span className="badge k-war">revert</span> : <span className="muted">live</span>}</td>
                    </tr>
                  ))}
                  {data.recent_edits.map((e) => (
                    <tr key={`${e.event_time}-${e.rev_id}`}>
                      <td>{ago(e.event_time, now)}</td>
                      <td>{who(e.user, e.bot, e.unregistered)}</td>
                      <td className={`num ${(e.delta ?? 0) < 0 ? 'neg' : 'pos'}`}>{e.delta === undefined ? '' : signed(e.delta)}</td>
                      <td className="summary">
                        {e.is_revert && <span className="badge k-war">revert</span>} {stripWikitext(e.comment)}
                        {e.rev_id && (
                          <>
                            {' '}
                            <a className="link" href={`https://en.wikipedia.org/w/index.php?diff=${e.rev_id}`} target="_blank" rel="noreferrer">
                              diff
                            </a>
                          </>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </section>
          </>
        )}
      </aside>
    </div>
  )
}

function activityBars(d: ArticleData, live: LiveEdit[], hours: number, binMin: number, now: number): Bar[] {
  const binMs = binMin * 60_000
  const end = Math.floor(now / binMs) * binMs
  const start = end - hours * 3_600_000 + binMs
  const n = Math.round((end - start) / binMs) + 1
  const human = new Array(n).fill(0)
  const bots = new Array(n).fill(0)
  const marks: string[] = new Array(n).fill('')
  const idx = (t: number) => Math.floor((t - start) / binMs)
  for (const m of d.minutes) {
    const i = idx(Date.parse(m.minute))
    if (i >= 0 && i < n) {
      human[i] += m.human_edits
      bots[i] += m.bot_edits
    }
  }
  const seenUntil = d.minutes.length ? Date.parse(d.minutes[d.minutes.length - 1].minute) + 60_000 : 0
  for (const e of live) {
    const t = Date.parse(e.t)
    const i = idx(t)
    if (t >= seenUntil && i >= 0 && i < n) (e.bot ? bots : human)[i]++
  }
  for (const a of d.detections) {
    const i = idx(Date.parse(a.started_at))
    if (i >= 0 && i < n) marks[i] = KIND[a.kind].icon
  }
  return human.map((v, i) => {
    const t = new Date(start + i * binMs)
    const hhmm = t.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
    return { key: hhmm, label: hhmm, value: v, detail: bots[i] ? `+${bots[i]} by bots (not counted)` : undefined, mark: marks[i] || undefined }
  })
}

const who = (u: string, bot: boolean, anon: boolean) => (
  <span title={anon ? 'Logged-out (temporary account)' : bot ? 'Bot account' : 'Registered editor'}>
    {u}
    {bot && <span className="tag">bot</span>}
    {anon && <span className="tag">logged out</span>}
  </span>
)
const signed = (n: number) => `${n > 0 ? '+' : ''}${n.toLocaleString()}`
/** Edit summaries contain wiki markup like [[Link|text]] and /* section *\/. Show plain text. */
const stripWikitext = (s: string) =>
  s
    .replace(/\[\[(?:[^|\]]*\|)?([^\]]*)\]\]/g, '$1')
    .replace(/\/\*\s*(.*?)\s*\*\//g, '§ $1 ·')
    .trim()
