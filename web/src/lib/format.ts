import type { Detection, Kind } from './api'

export const KIND: Record<Kind, { label: string; icon: string; cls: string }> = {
  spike: { label: 'Breaking', icon: '⚡', cls: 'k-spike' },
  edit_war: { label: 'Edit war', icon: '⚔', cls: 'k-war' },
  vandalism: { label: 'Vandalism', icon: '⛨', cls: 'k-vandal' },
}

export function ago(iso: string | number | undefined, now = Date.now()): string {
  if (iso === undefined) return ''
  const t = typeof iso === 'number' ? iso : Date.parse(iso)
  const s = Math.max(0, Math.round((now - t) / 1000))
  if (s < 5) return 'just now'
  if (s < 60) return `${s}s ago`
  const m = Math.round(s / 60)
  if (m < 60) return `${m} min ago`
  const h = Math.round(m / 60)
  if (h < 48) return `${h} h ago`
  return `${Math.round(h / 24)} d ago`
}

export const fmt = new Intl.NumberFormat('en-US')

/** One plain-English sentence on why the detector fired. */
export function why(d: Detection): string {
  if (d.kind === 'spike') {
    const edits = d.peak_edits ?? d.edits ?? 0
    const exp = d.expected ?? 0
    const normal = exp < 0.1 ? 'normally almost none' : `normally about ${exp.toFixed(1)}`
    return `${edits} edits from ${d.editors ?? '?'} different people in 10 minutes (${normal}).`
  }
  if (d.kind === 'edit_war') {
    const [a, b] = d.participants ?? []
    return `${d.reverts} reverts in an hour between ${a ?? '?'} and ${b ?? '?'}, each undoing the other.`
  }
  const who = d.participants?.length === 1 ? d.participants[0] : `${d.participants?.length ?? 0} editors`
  return `${d.reverts} edits by ${who} reverted as vandalism within 30 minutes.`
}
