import { useEffect, useState } from 'react'
import { fngTone, getCmcPulse, useCmcEnabled, type CmcPulse } from '../lib/cmc'
import { pct, usd } from '../lib/format'
import { visibleInterval } from '../lib/poll'

/* CMC 2026-12-08 (v2): the whole-market read at the top of Discover > Trending,
 * right above the CoinGecko window chips. Fear and Greed gauge with its 30 day
 * trend, total crypto market cap and its 24h move, BTC dominance, and one plain
 * sentence on what the mood means for sizing a memecoin trade. No separate
 * screen: it sits on the board traders already use. Renders nothing while
 * CoinMarketCap is off. Goes in src/components/CmcPulseStrip.tsx. */

function FngGauge({ value, size = 44 }: { value: number | null | undefined; size?: number }) {
  const { color } = fngTone(value)
  const r = size / 2 - 4
  const c = Math.PI * r
  const p = Math.max(0, Math.min(100, value ?? 0)) / 100
  const arc = `M4 ${size / 2} A${r} ${r} 0 0 1 ${size - 4} ${size / 2}`
  return (
    <svg width={size} height={size / 2 + 6} viewBox={`0 0 ${size} ${size / 2 + 6}`} aria-label={`Fear and Greed ${value ?? ''}`}>
      <path d={arc} fill="none" stroke="rgba(255,255,255,0.08)" strokeWidth="5" strokeLinecap="round" />
      <path d={arc} fill="none" stroke={color} strokeWidth="5" strokeLinecap="round" strokeDasharray={`${c * p} ${c}`} />
      <text x={size / 2} y={size / 2 + 4} textAnchor="middle" fontSize="12" fontWeight="700" fill="currentColor" className="tabular">
        {value == null ? '–' : Math.round(value)}
      </text>
    </svg>
  )
}

function Spark({ points, w = 64, h = 18, color }: { points: number[]; w?: number; h?: number; color: string }) {
  if (points.length < 2) return null
  const lo = Math.min(...points), hi = Math.max(...points), span = hi - lo || 1
  const d = points.map((v, i) => `${i ? 'L' : 'M'}${(i / (points.length - 1)) * w},${h - ((v - lo) / span) * h}`).join(' ')
  return <svg width={w} height={h} viewBox={`0 0 ${w} ${h}`}><path d={d} fill="none" stroke={color} strokeWidth="1.5" /></svg>
}

export function CmcPulseStrip() {
  const on = useCmcEnabled()
  const [p, setP] = useState<CmcPulse | null>(null)

  useEffect(() => {
    if (!on) return
    const load = () => { getCmcPulse().then(setP).catch(() => {}) }
    load()
    return visibleInterval(load, 120_000, 0.1)
  }, [on])

  if (!on || !p?.ok || !p.cmc_enabled) return null
  const fng = p.fng, g = p.global
  const tone = fngTone(fng?.value)
  const mcChg = g?.total_mc_chg_24h

  return (
    <div className="surface-card mx-3 mt-2 p-2.5" data-testid="cmc-pulse-strip">
      <div className="flex items-center gap-3">
        <div className="flex flex-col items-center" style={{ color: tone.color }}>
          <FngGauge value={fng?.value} />
          <span className="-mt-0.5 text-[9.5px] font-semibold">{fng?.label || tone.word}</span>
        </div>
        <div className="grid flex-1 grid-cols-2 gap-x-3 gap-y-0.5 text-[11px]">
          <span className="text-[var(--color-text-muted)]">Crypto mcap</span>
          <span className="text-right tabular font-semibold">
            {usd(g?.total_mc)}{' '}
            <span style={{ color: (mcChg ?? 0) >= 0 ? 'var(--color-up)' : 'var(--color-down)' }}>{pct(mcChg)}</span>
          </span>
          <span className="text-[var(--color-text-muted)]">BTC dominance</span>
          <span className="text-right tabular font-semibold">{g?.btc_dom == null ? '–' : g.btc_dom.toFixed(1) + '%'}</span>
          <span className="text-[var(--color-text-muted)]">Fear and Greed 30d</span>
          <span className="flex justify-end"><Spark points={(fng?.history || []).map((h) => h.v)} color={tone.color} /></span>
        </div>
      </div>
      {p.line && <p className="mt-1.5 text-[11px] leading-snug text-[var(--color-text-dim)]">{p.line}</p>}
      <div className="mt-1 text-right text-[10px] text-[var(--color-text-muted)]">
        <a href="https://coinmarketcap.com/api/" target="_blank" rel="noreferrer">Data: CoinMarketCap</a>
      </div>
    </div>
  )
}
