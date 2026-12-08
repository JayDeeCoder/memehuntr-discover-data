import { Link } from 'react-router-dom'
import { CG_TFS, type CgTf } from '../lib/cg'

/* CG 2026-12-03: the trending window (5m / 1h / 6h / 24h) for boards ranked by
 * CoinGecko, with the attribution CoinGecko's API terms ask for. One row,
 * sized like the app's other filter pills. */
export function CgTfChips({ value, onChange, radarLink = true }: { value: CgTf; onChange: (tf: CgTf) => void; radarLink?: boolean }) {
  return (
    <div className="flex items-center gap-1.5 px-3 pt-2" data-testid="cg-tf-chips">
      {CG_TFS.map((tf) => (
        <button
          key={tf}
          onClick={() => onChange(tf)}
          className={`tap-shrink rounded-lg px-2.5 py-1 text-[11.5px] font-semibold tabular ${
            value === tf ? 'bg-[var(--color-amber-dim)] text-[var(--color-amber)]' : 'bg-white/[0.04] text-[var(--color-text-muted)]'
          }`}
        >
          {tf}
        </button>
      ))}
      <span className="ml-auto flex items-center gap-2 text-[10px] text-[var(--color-text-muted)]">
        {radarLink && (
          <Link to="/radar" className="font-semibold text-[var(--color-text-dim)] hover:text-[var(--color-text)]">Radar</Link>
        )}
        <a href="https://www.coingecko.com/en/api" target="_blank" rel="noopener noreferrer" className="hover:text-[var(--color-text-dim)]">
          Data: CoinGecko
        </a>
      </span>
    </div>
  )
}
