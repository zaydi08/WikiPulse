// Types mirror the Go API (see /api/docs). Keep them in sync with internal/api.

export type Kind = 'spike' | 'edit_war' | 'vandalism'

export interface ArticleRate {
  wiki: string
  title: string
  edits: number
  editors: number
  expected: number
  z: number
  spiking: boolean
}

export interface TrendingSnapshot {
  as_of: string | null
  generated_at?: string
  window?: string
  articles: ArticleRate[]
}

/** A detection as stored (REST) or as streamed (SSE alert): fields overlap. */
export interface Detection {
  alert_id: string
  kind: Kind
  status?: 'opened' | 'updated'
  wiki: string
  title: string
  started_at: string
  last_at?: string
  at?: string
  updates?: number
  edits?: number
  peak_edits?: number
  editors?: number
  expected?: number
  z?: number
  reverts?: number
  participants?: string[]
}

export interface LiveEdit {
  t: string
  wiki: string
  title: string
  user: string
  bot: boolean
  unregistered: boolean
  delta: number
  new: boolean
  revert: boolean
}

export interface Stats {
  stats: {
    edits_last_hour: number
    edits_last_5min: number
    human_edits_last_hour: number
    wikis_last_hour: number
    latest_edit_at?: string
    detections_last_24h: Record<Kind, number>
    total_edits_stored: number
  }
  live_clients: number
}

export interface MinuteBucket {
  minute: string
  human_edits: number
  bot_edits: number
  editors: number
  reverts: number
}

export interface ArticleData {
  wiki: string
  title: string
  hours: number
  minutes: MinuteBucket[]
  detections: Detection[]
  recent_edits: {
    event_time: string
    user: string
    bot: boolean
    unregistered: boolean
    delta?: number
    is_revert: boolean
    comment: string
    rev_id?: number
  }[]
  pageviews?: { date: string; views: number }[]
  pageviews_error?: string
}

async function get<T>(path: string): Promise<T> {
  const res = await fetch(path)
  if (!res.ok) {
    const body = await res.json().catch(() => ({}))
    throw new Error(body.error ?? `${res.status} ${res.statusText}`)
  }
  return res.json()
}

export const api = {
  trending: (limit = 25) => get<TrendingSnapshot>(`/api/v1/trending?limit=${limit}`),
  detections: (limit = 30) => get<{ detections: Detection[] }>(`/api/v1/detections?limit=${limit}`),
  stats: () => get<Stats>('/api/v1/stats'),
  article: (title: string, hours = 24, wiki = 'enwiki') =>
    get<ArticleData>(`/api/v1/article?wiki=${encodeURIComponent(wiki)}&title=${encodeURIComponent(title)}&hours=${hours}`),
}

export function wikiUrl(title: string, wiki = 'enwiki') {
  const lang = wiki.replace(/wiki$/, '')
  return `https://${lang}.wikipedia.org/wiki/${encodeURIComponent(title.replace(/ /g, '_'))}`
}
