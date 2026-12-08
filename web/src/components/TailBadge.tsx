import type { TailGrade } from '../lib/cg'

/* CG 2026-12-03: how tradeable a long-tail coin is right now (coingecko.py
 * tail_grade: depth, turnover, age, holder spread). A small inline pill, sized
 * to sit inside an existing card line without growing the row. */
const TONE: Record<string, { fg: string; bg: string }> = {
  Fragile: { fg: 'var(--color-down)', bg: 'var(--color-down-dim)' },
  Watch: { fg: 'var(--color-amber)', bg: 'var(--color-amber-dim)' },
  Active: { fg: 'var(--color-violet)', bg: 'rgba(167,139,250,0.14)' },
  Deep: { fg: 'var(--color-up)', bg: 'var(--color-up-dim)' },
}

export function TailBadge({ tail, className = '' }: { tail?: TailGrade | null; className?: string }) {
  if (!tail?.grade) return null
  const t = TONE[tail.grade] || TONE.Watch
  const p = tail.parts
  const title = p
    ? `Tail grade ${tail.grade} (${Math.round(tail.score)}/100). Depth ${p.depth}/30, turnover ${p.activity}/25 (${p.turnover}x), age ${p.age}/20, spread ${p.spread}/25. Data: CoinGecko API`
    : `Tail grade ${tail.grade}. Data: CoinGecko API`
  return (
    <span
      title={title}
      data-testid="tail-badge"
      className={`flex-none rounded-[5px] px-1 py-px text-[9px] font-bold uppercase leading-[12px] tracking-wide ${className}`}
      style={{ color: t.fg, background: t.bg }}
    >
      {tail.grade}
    </span>
  )
}
