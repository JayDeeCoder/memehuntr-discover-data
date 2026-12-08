import { useSyncExternalStore } from 'react'
import { api } from './api'

/* CMC 2026-12-08 (v2): COINMARKETCAP, NEXT TO COINGECKO, ON SCREENS WE HAVE.
 *
 * The box holds the CoinMarketCap key and answers /api/cmc/* (cmc.py) and folds
 * a `cmc` cross-check block into /api/coin. No key ever reaches the client.
 * Every answer carries cmc_enabled; while the key is off the Discover header
 * strip and the coin-page cross-check render nothing and the app looks exactly
 * as before. Goes in src/lib/cmc.ts. */

export interface CmcFng {
  ok: boolean
  value: number | null
  label: string
  updated?: string
  history: { t: number; v: number; label: string }[]
}

export interface CmcGlobal {
  ok: boolean
  total_mc: number | null
  total_mc_chg_24h: number | null
  total_vol_24h: number | null
  total_vol_chg_24h: number | null
  btc_dom: number | null
  btc_dom_chg_24h: number | null
  eth_dom: number | null
  active_coins?: number
}

export interface CmcPulse {
  ok: boolean
  cmc_enabled: boolean
  reason?: string
  fng?: CmcFng
  global?: CmcGlobal
  line?: string
  endpoints?: string[]
  attribution?: string
  as_of?: number
}

/** The cross-check the box folds into /api/coin as `cmc`. */
export interface CoinCmc {
  listed: boolean
  id?: number
  symbol?: string
  name?: string
  rank?: number | null
  url?: string
  price?: number | null
  chg_1h?: number | null
  chg_24h?: number | null
  vol_24h?: number | null
  mc?: number | null
  fdv?: number | null
  /** (ours - CMC) / CMC, in %. */
  price_gap_pct?: number | null
  mc_gap_pct?: number | null
  symbol_match?: boolean
  as_of?: number
}

// ── the flag ───────────────────────────────────────────────────────────────
let enabled: boolean | null = null
let asked = false
const subs = new Set<() => void>()
function ask() {
  if (asked) return
  asked = true
  api<{ cmc_enabled?: boolean }>('/app_config', undefined, { ttlMs: 300_000 })
    .then((d) => { enabled = !!d?.cmc_enabled })
    .catch(() => { enabled = false })
    .finally(() => { for (const f of subs) f() })
}
function note(flag: boolean | undefined) {
  if (typeof flag !== 'boolean' || flag === enabled) return
  enabled = flag
  for (const f of subs) f()
}
export function useCmcEnabled(): boolean {
  return useSyncExternalStore(
    (fn) => { subs.add(fn); ask(); return () => { subs.delete(fn) } },
    () => enabled === true,
  )
}

// ── feeds (the box caches 15 min; the client 60 s) ─────────────────────────
export const getCmcPulse = () =>
  api<CmcPulse>('/cmc/pulse', undefined, { ttlMs: 60_000, timeoutMs: 12_000 }).then((d) => { note(d?.cmc_enabled); return d })

/** Fear and Greed bands, same cut points CoinMarketCap uses. */
export function fngTone(v: number | null | undefined): { color: string; word: string } {
  if (v == null) return { color: 'var(--color-text-muted)', word: '' }
  if (v < 25) return { color: 'var(--color-down)', word: 'Extreme fear' }
  if (v < 45) return { color: 'var(--color-amber)', word: 'Fear' }
  if (v <= 55) return { color: 'var(--color-text-dim)', word: 'Neutral' }
  if (v <= 75) return { color: 'var(--color-violet)', word: 'Greed' }
  return { color: 'var(--color-up)', word: 'Extreme greed' }
}

/** How far apart two sources are, as one word for the coin page. */
export function gapTone(g: number | null | undefined): { color: string; word: string } {
  if (g == null) return { color: 'var(--color-text-muted)', word: '' }
  const a = Math.abs(g)
  if (a <= 3) return { color: 'var(--color-up)', word: 'agrees' }
  if (a <= 10) return { color: 'var(--color-amber)', word: 'drift' }
  return { color: 'var(--color-down)', word: 'mismatch' }
}
