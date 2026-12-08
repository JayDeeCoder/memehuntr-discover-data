import { gapTone, type CoinCmc } from '../lib/cmc'
import { pct, priceStr, usd } from '../lib/format'

/* CMC 2026-12-08: the coin page's CROSS-CHECK, inside Safety check right under
 * Market read (CoinGecko). Our price and market cap come from the onchain tape
 * and CoinGecko; this row lays CoinMarketCap's numbers next to them with the
 * gap in %, so a trader sees in one glance whether two independent sources
 * agree before buying. A symbol that differs from CMC's listing, or a gap over
 * 10%, is flagged red (wrong pool, impostor token or a stale feed).
 * Coins CMC does not list say so in one line: that is the long tail, where
 * CoinGecko's onchain data is the only source. Goes in
 * src/components/CmcCrossCheck.tsx. */

export function CmcCrossCheck({ cmc }: { cmc: CoinCmc }) {
  if (!cmc.listed) {
    return (
      <div className="mt-3 border-t border-[var(--color-line)] pt-3" data-testid="coin-cmc-check">
        <div className="mb-1 text-[10px] font-semibold uppercase tracking-wide text-[var(--color-text-muted)]">Cross-check</div>
        <p className="text-[11.5px] text-[var(--color-text-dim)]">Not listed on CoinMarketCap yet. Onchain data only.</p>
      </div>
    )
  }
  const pg = gapTone(cmc.price_gap_pct)
  const mg = gapTone(cmc.mc_gap_pct)
  const rows: [string, string, string?][] = []
  rows.push(['CMC rank', cmc.rank ? `#${cmc.rank}` : '–'])
  rows.push(['Listed as', `${cmc.symbol || '?'}`, cmc.symbol_match === false ? 'var(--color-down)' : undefined])
  if (cmc.price != null) rows.push(['CMC price', priceStr(cmc.price)])
  if (cmc.price_gap_pct != null) rows.push(['Price gap', `${pct(cmc.price_gap_pct)} ${pg.word}`, pg.color])
  if (cmc.mc != null) rows.push(['CMC mcap', usd(cmc.mc)])
  if (cmc.mc_gap_pct != null) rows.push(['Mcap gap', `${pct(cmc.mc_gap_pct)} ${mg.word}`, mg.color])
  if (cmc.vol_24h != null) rows.push(['CMC 24h vol', usd(cmc.vol_24h)])
  if (cmc.chg_24h != null) rows.push(['CMC 24h', pct(cmc.chg_24h), cmc.chg_24h >= 0 ? 'var(--color-up)' : 'var(--color-down)'])
  return (
    <div className="mt-3 border-t border-[var(--color-line)] pt-3" data-testid="coin-cmc-check">
      <div className="mb-1.5 flex items-center justify-between text-[10px] font-semibold uppercase tracking-wide text-[var(--color-text-muted)]">
        <span>Cross-check</span>
        {cmc.url && <a href={cmc.url} target="_blank" rel="noreferrer" className="normal-case tracking-normal font-normal">Data: CoinMarketCap</a>}
      </div>
      {cmc.symbol_match === false && (
        <p className="mb-1.5 text-[11.5px] text-[var(--color-down)]">
          CoinMarketCap lists this mint as {cmc.symbol}{cmc.name ? ` (${cmc.name})` : ''}. Check you have the right coin.
        </p>
      )}
      <div className="grid grid-cols-2 gap-x-3 gap-y-2">
        {rows.map(([label, v, tone]) => (
          <div key={label} className="flex min-w-0 items-center justify-between gap-1.5 text-[11.5px]">
            <span className="flex-none text-[var(--color-text-dim)]">{label}</span>
            <span className="tabular truncate font-semibold" style={{ color: tone || 'var(--color-text)' }}>{v}</span>
          </div>
        ))}
      </div>
    </div>
  )
}
