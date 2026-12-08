import { useSyncExternalStore } from 'react'
import { api, resolveImage, type PoolRow } from './api'

/* CG 2026-12-03: COINGECKO LONG-TAIL FEEDS, ON THE BOARDS WE ALREADY HAVE.
 *
 * The box holds the CoinGecko key and answers /api/radar/* (coingecko.py).
 * Nothing here ever sees a key. Every feed carries cg_enabled; when the key is
 * off (not installed, expired, refused, or killed) the box says so and every
 * caller keeps showing exactly what it showed before. /api/app_config carries
 * the same flag, read once per session here so screens can hide CG-only UI. */

export type TailGradeName = 'Fragile' | 'Watch' | 'Active' | 'Deep'
export interface TailGrade {
  grade: TailGradeName
  score: number
  parts?: { depth: number; activity: number; age: number; spread: number; spread_src: string; turnover: number }
}

/** A CoinGecko board row: the app's PoolRow plus the fields CG adds. */
export interface CgRow extends PoolRow {
  src?: 'coingecko'
  tail?: TailGrade
  fdv?: number | null
  mc_is_fdv?: boolean
  dex?: string
  chg_tf?: number | null
  vol_tf?: number | null
  tf?: string
  vol_h24?: number | null
  change_h1?: number | null
  change_h6?: number | null
  created_at?: number | null
  rank?: number
}

export interface CgFeed {
  ok: boolean
  cg_enabled: boolean
  reason?: string
  rows: CgRow[]
  endpoint?: string
  as_of?: number
}

export type CgTf = '5m' | '1h' | '6h' | '24h'
export const CG_TFS: CgTf[] = ['5m', '1h', '6h', '24h']

// ── the flag ───────────────────────────────────────────────────────────────
let enabled: boolean | null = null
let asked = false
const subs = new Set<() => void>()
function ask() {
  if (asked) return
  asked = true
  api<{ cg_enabled?: boolean }>('/app_config', undefined, { ttlMs: 300_000 })
    .then((d) => { enabled = !!d?.cg_enabled })
    .catch(() => { enabled = false })
    .finally(() => { for (const f of subs) f() })
}
/** Feeds also report the flag; the latest answer wins (a key that expires mid
 *  session turns the CG UI off on the next poll, no reload). */
function note(flag: boolean | undefined) {
  if (typeof flag !== 'boolean' || flag === enabled) return
  enabled = flag
  for (const f of subs) f()
}
export function useCgEnabled(): boolean {
  return useSyncExternalStore(
    (fn) => { subs.add(fn); ask(); return () => { subs.delete(fn) } },
    () => enabled === true,
  )
}

// ── feeds ──────────────────────────────────────────────────────────────────
function norm(d: CgFeed): CgFeed {
  note(d?.cg_enabled)
  const rows = (d?.rows || []).map((r) => ({
    ...r,
    image: resolveImage(r.image) || '',
    // PoolRow fields the cards read as numbers
    mc: r.mc ?? 0,
    liquidity: r.liquidity ?? 0,
    vol_m5: r.vol_m5 ?? 0,
    change_m5: r.change_m5 ?? 0,
    age_min: r.age_min ?? 0,
    buys: r.buys ?? 0,
    sells: r.sells ?? 0,
  }))
  return { ...d, rows }
}

const feed = (path: string, params?: Record<string, string>, ttlMs = 20_000) =>
  api<CgFeed>(path, params, { ttlMs, timeoutMs: 12_000 }).then(norm)

export const getCgTrending = (tf: CgTf) => feed('/radar/trending', { tf })
export const getCgFresh = () => feed('/radar/new')
export const getCgLatest = () => feed('/radar/new', { latest: '1' }, 30_000)
export const getCgMovers = (window: CgTf = '1h') => feed('/radar/movers', { window })

/** CoinGecko's newest pools that are NOT on pump.fun (the box's own stream
 *  already covers pump.fun launches the second they mint). */
export const notPumpFun = (r: CgRow) => r.dex !== 'pump-fun' && r.dex !== 'pumpswap'

/** CoinGecko facts the box folds into /api/coin as `cg`. */
export interface CoinCg {
  gt_score?: number | null
  gt_score_details?: Record<string, number> | null
  holders?: number | null
  top10_pct?: number | null
  fdv?: number | null
  market_cap?: number | null
  liquidity?: number | null
  pool_count?: number | null
  top_pool?: string
  top_dex?: string
  volume_h24?: number | null
  tail?: TailGrade | null
  as_of?: number
}
