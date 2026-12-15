import { useCallback, useEffect, useMemo, useState } from 'react'
import { ArticleView } from './components/ArticleView'
import { Alerts } from './components/Alerts'
import { Pulse } from './components/Pulse'
import { Trending } from './components/Trending'
import { api, type Detection, type Stats } from './lib/api'
import { KIND, ago, fmt } from './lib/format'
import { useLive } from './lib/useLive'

export default function App() {
  const [seed, setSeed] = useState<Detection[]>([])
  const [stats, setStats] = useState<Stats | null>(null)
  const [now, setNow] = useState(Date.now())
  const [article, setArticle] = useState<string | null>(() => new URLSearchParams(location.search).get('article'))
  const live = useLive(seed)

  useEffect(() => {
    api.detections(40).then((r) => setSeed(r.detections)).catch(() => {})
    const loadStats = () => api.stats().then(setStats).catch(() => {})
    loadStats()
    const s = setInterval(loadStats, 10_000)
    const t = setInterval(() => setNow(Date.now()), 1000)
    return () => {
      clearInterval(s)
      clearInterval(t)
    }
  }, [])

  // Article panel state lives in the URL (?article=...) so it can be shared and survives reload.
  const open = useCallback((title: string) => {
    history.pushState(null, '', `?article=${encodeURIComponent(title)}`)
    setArticle(title)
  }, [])
  const close = useCallback(() => {
    history.pushState(null, '', location.pathname)
    setArticle(null)
  }, [])
  useEffect(() => {
    const onPop = () => setArticle(new URLSearchParams(location.search).get('article'))
    window.addEventListener('popstate', onPop)
    return () => window.removeEventListener('popstate', onPop)
  }, [])

  const hot = useMemo(() => new Set((live.trending?.articles ?? []).slice(0, 10).map((a) => a.title)), [live.trending])
  const recent = live.edits.filter((e) => !e.bot).slice(0, 12)
  const s = stats?.stats
  const det = s?.detections_last_24h

  return (
    <div className="app">
      <header className="top">
        <div className="brand">
          <svg viewBox="0 0 32 32" className="logo" aria-hidden>
            <path d="M4 17h6l3-8 5 15 3-7h7" />
          </svg>
          <div>
            <h1>WikiPulse</h1>
            <p className="tag-line">Breaking news, spotted from Wikipedia edits as they happen</p>
          </div>
        </div>
        <div className={`conn ${live.conn}`} role="status">
          <span className="beacon" />
          {live.conn === 'live' ? 'Live' : live.conn === 'connecting' ? 'Connecting…' : 'Reconnecting…'}
          {live.lastEventAt && <span className="muted"> · last update {ago(live.lastEventAt, now)}</span>}
        </div>
      </header>

      <section className="stats" aria-label="Key numbers">
        <Stat value={fmt.format(live.editsPerMin)} label="edits / min, English Wikipedia" hint="People and bots, counted in your browser from the live stream over the last 60 s" />
        <Stat value={s ? fmt.format(s.human_edits_last_hour) : '–'} label="edits by people, last hour" hint={`All wikis${s ? `: ${s.wikis_last_hour} of them` : ''}. Bots excluded.`} />
        <Stat value={det ? fmt.format(det.spike) : '–'} label={`${KIND.spike.icon} breaking, 24 h`} cls="k-spike" />
        <Stat value={det ? fmt.format(det.edit_war) : '–'} label={`${KIND.edit_war.icon} edit wars, 24 h`} cls="k-war" />
        <Stat value={det ? fmt.format(det.vandalism) : '–'} label={`${KIND.vandalism.icon} vandalism, 24 h`} cls="k-vandal" />
      </section>

      <main className="grid">
        <div className="col">
        <section className="panel pulse-panel" aria-labelledby="pulse-h">
          <header className="panel-h">
            <h2 id="pulse-h">The pulse</h2>
            <span className="muted small">every edit to English Wikipedia, last 60 seconds · hover a dot, click to open</span>
          </header>
          <Pulse subscribe={live.onEdit} hotTitles={hot} onPick={open} />
          <ul className="ticker" aria-label="Latest edits by people">
            {recent.map((e) => (
              <li key={e.t + e.title + e.user}>
                <button onClick={() => open(e.title)}>
                  <span className={`delta ${e.delta < 0 ? 'neg' : 'pos'}`}>
                    {e.delta > 0 ? '+' : ''}
                    {e.delta}
                  </span>
                  <span className="tk-title">{e.title}</span>
                  <span className="muted tk-user">{e.user}</span>
                </button>
              </li>
            ))}
          </ul>
        </section>

        <Alerts alerts={live.alerts} onPick={open} now={now} />
        </div>
        <div className="col">
        <Trending snap={live.trending} onPick={open} now={now} />

        <section className="panel how" aria-labelledby="how-h">
          <h2 id="how-h">How it works</h2>
          <ol>
            <li>
              <b>Listen.</b> A Go service holds one connection to Wikimedia's public live stream and receives every edit on every wiki (~30 per second).
            </li>
            <li>
              <b>Queue.</b> Each edit goes into Kafka (Redpanda), keyed by article, so nothing is lost if a part restarts.
            </li>
            <li>
              <b>Detect.</b> For each article, the processor compares the last 10 minutes to that article's own normal rate. It raises <i>Breaking</i>{' '}
              when ≥5 edits from ≥3 people come in far above normal, <i>Edit war</i> when two people keep undoing each other, and{' '}
              <i>Vandalism</i> when bad edits keep getting reverted.
            </li>
            <li>
              <b>Store &amp; serve.</b> Postgres keeps the history, Redis the live top list, and this page gets updates pushed over Server-Sent Events.
            </li>
          </ol>
          <p className="muted small">
            <a className="link" href="/api/docs">API docs</a> · <a className="link" href="https://github.com/zaydi08/WikiPulse">Source on GitHub</a>
            {stats ? ` · ${fmt.format(stats.stats.total_edits_stored)} edits stored · ${stats.live_clients} watching now` : ''}
          </p>
        </section>
        </div>
      </main>

      {article && <ArticleView title={article} onClose={close} subscribe={live.onEdit} now={now} />}
    </div>
  )
}

function Stat({ value, label, hint, cls }: { value: string; label: string; hint?: string; cls?: string }) {
  return (
    <div className={`stat ${cls ?? ''}`} title={hint}>
      <span className="stat-v">{value}</span>
      <span className="stat-l">{label}</span>
    </div>
  )
}
