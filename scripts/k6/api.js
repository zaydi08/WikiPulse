// Dashboard-like traffic: mostly trending and stats, some alerts and article pages.
// Each virtual user sends its next request as soon as the last one finishes.
import http from 'k6/http'
import { check } from 'k6'

const BASE = __ENV.BASE || 'http://localhost:8080'
export const options = {
  scenarios: { api: { executor: 'constant-vus', vus: Number(__ENV.VUS || 50), duration: __ENV.DURATION || '30s' } },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    checks: ['rate>0.999'],
    'http_req_duration{route:trending}': ['p(95)<250'],
    'http_req_duration{route:stats}': ['p(95)<250'],
    'http_req_duration{route:detections}': ['p(95)<250'],
    'http_req_duration{route:article}': ['p(95)<250'],
  },
}

// Use a few real titles. Each title's pageviews are fetched from Wikimedia at
// most once and then cached, so a load test never hammers their API.
export function setup() {
  const titles = http.get(`${BASE}/api/v1/trending?limit=10`).json('articles').map((a) => a.title)
  titles.forEach((t) => http.get(articleURL(t)))
  return { titles }
}

const articleURL = (t) => `${BASE}/api/v1/article?hours=6&title=${encodeURIComponent(t)}`

export default function ({ titles }) {
  const r = Math.random()
  let route, url
  if (r < 0.4) [route, url] = ['trending', `${BASE}/api/v1/trending`]
  else if (r < 0.7) [route, url] = ['stats', `${BASE}/api/v1/stats`]
  else if (r < 0.85) [route, url] = ['detections', `${BASE}/api/v1/detections?limit=40`]
  else [route, url] = ['article', articleURL(titles[Math.floor(Math.random() * titles.length)])]
  const res = http.get(url, { tags: { route, name: route } })
  check(res, { 'status is 200': (x) => x.status === 200 })
}
