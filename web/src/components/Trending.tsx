import type { ArticleRate, TrendingSnapshot } from '../lib/api'
import { ago } from '../lib/format'

const ROW = 52 // px; rows are absolutely positioned so reordering animates

/**
 * Live trending list. Each row keeps its DOM node (keyed by title) and moves to
 * its new rank with a CSS transform transition, so you *see* an article climb.
 */
export function Trending({ snap, onPick, now }: { snap: TrendingSnapshot | null; onPick: (t: string) => void; now: number }) {
  const arts = (snap?.articles ?? []).slice(0, 15)
  const maxEdits = Math.max(5, ...arts.map((a) => a.edits))
  // Render in a stable (alphabetical) DOM order; position comes from rank.
  const rank = new Map(arts.map((a, i) => [a.title, i]))
  const stable = [...arts].sort((a, b) => a.title.localeCompare(b.title))

  return (
    <section className="panel trending" aria-labelledby="trending-h">
      <header className="panel-h">
        <h2 id="trending-h">Trending now</h2>
        <span className="muted small" title="Ranked by distinct people editing, then by number of edits, over the last 10 minutes. Bot edits are excluded.">
          people editing · last 10 min {snap?.as_of ? `· updated ${ago(snap.as_of, now)}` : ''}
        </span>
      </header>
      {arts.length === 0 ? (
        <p className="empty">Waiting for the first snapshot…</p>
      ) : (
        <ol className="trend-list" style={{ height: arts.length * ROW }}>
          {stable.map((a) => (
            <Row key={a.title} a={a} rank={rank.get(a.title)!} maxEdits={maxEdits} onPick={onPick} />
          ))}
        </ol>
      )}
    </section>
  )
}

function Row({ a, rank, maxEdits, onPick }: { a: ArticleRate; rank: number; maxEdits: number; onPick: (t: string) => void }) {
  const heat = Math.min(1, Math.max(0, a.z / 8))
  return (
    <li
      className={`trend-row${a.spiking ? ' spiking' : ''}`}
      style={{ transform: `translateY(${rank * ROW}px)`, ['--heat' as string]: heat }}
    >
      <button onClick={() => onPick(a.title)} title={`Open ${a.title}`}>
        <span className="rank">{rank + 1}</span>
        <span className="t-main">
          <span className="t-title">
            {a.title}
            {a.spiking && <span className="badge k-spike">⚡ Breaking</span>}
          </span>
          <span className="bar-track" aria-hidden>
            <span className="bar" style={{ width: `${(a.edits / maxEdits) * 100}%` }} />
          </span>
        </span>
        <span className="t-num">
          <b>{a.editors}</b> {a.editors === 1 ? 'person' : 'people'}
          <br />
          <span className="muted">{a.edits} edits</span>
        </span>
      </button>
    </li>
  )
}
