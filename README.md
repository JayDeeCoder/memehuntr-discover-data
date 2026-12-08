# MemeHuntr Discover data: CoinGecko + CoinMarketCap

The data layer behind the **Discover** tab and coin page of [MemeHuntr](https://memehuntr.fun), a live
Solana memecoin trading app (web: https://app.memehuntr.fun, iOS: MemeHuntr on the App Store).
This repo holds only the market-data integration code. The rest of the app is private.

Live: https://app.memehuntr.fun (Discover > Trending, then open any coin and expand Safety check).

## What it does

**CoinGecko (onchain, long tail).** Discover > Trending shows CoinGecko's trending pools across every
Solana DEX with 5m / 1h / 6h / 24h window chips; Discover > New adds new pools from non-pump.fun venues;
every CoinGecko row carries a tail grade (Fragile / Watch / Active / Deep) that answers "can this coin
actually be traded right now"; the coin page gets GT score, FDV, pool count, top DEX, holders and top-10 share.

**CoinMarketCap (market context + cross-check).**
- *Market pulse* at the top of Discover > Trending: Fear and Greed with its 30 day trend, total crypto
  market cap and its 24h move, BTC dominance, and one plain sentence on what the mood means for trade size.
- *Cross-check* on the coin page: for any Solana mint CoinMarketCap tracks, CMC's rank, listed symbol, price,
  market cap and 24h volume sit next to our onchain/CoinGecko numbers with the gap in %. A gap over 10% or a
  symbol that differs from CMC's listing is flagged red: wrong pool, impostor token or a stale feed.
  Coins CMC does not list say so: that is the long tail, where onchain data is the only source.
- *Solana index*: every Solana token CMC lists, mint -> CMC id, rebuilt daily from the map endpoint.

## Endpoints

### CoinMarketCap (`https://pro-api.coinmarketcap.com`, free Basic plan) - `server/cmc.py`
| Endpoint | Used for |
|---|---|
| `/v3/fear-and-greed/latest` | Discover header gauge, label, sizing sentence |
| `/v3/fear-and-greed/historical?limit=30` | 30 day trend line |
| `/v1/global-metrics/quotes/latest` | Total crypto market cap + 24h change, BTC dominance |
| `/v1/cryptocurrency/map?aux=platform` | Solana mint -> CMC id index |
| `/v2/cryptocurrency/quotes/latest?id=` | Coin page cross-check (batched up to 100 ids) |

### CoinGecko (`https://pro-api.coingecko.com/api/v3`) - `server/coingecko.py`
| Endpoint | Used for |
|---|---|
| `/onchain/networks/solana/trending_pools?duration=5m\|1h\|6h\|24h` | Discover > Trending + window chips |
| `/onchain/networks/solana/new_pools` | Discover > New (non-pump.fun venues) |
| `/onchain/pools/megafilter` | Fresh 48h and Movers boards |
| `/onchain/networks/solana/tokens/{mint}?include=top_pools` | Coin page FDV, pools, top DEX, tail grade |
| `/onchain/networks/solana/tokens/{mint}/info` | GT score, holders, top-10 share, identity |
| `/onchain/networks/solana/tokens/multi/{mints}` | Names and images for unnamed coins |
| `/onchain/networks/solana/tokens/{mint}/top_holders` | Top-10 holder share |
| `/onchain/networks/solana/pools/{pool}/ohlcv/{tf}` | Chart candle fill |

## Solana usage
Everything is keyed by Solana mint address. CoinGecko rows are Solana pools; CMC listings are mapped to
mints through `platform.token_address` (SOL itself maps to wrapped SOL). Every row opens MemeHuntr's own
coin page for that mint, where the coin can be bought in one tap through Jupiter.

## Architecture
```
iOS app / app.memehuntr.fun (React)      no API key on any client
      | /api/coin  /api/cmc/*  /api/radar/*  /api/app_config (cg_enabled, cmc_enabled)
      v
MemeHuntr API server (Python)
   cmc.py        one CMC client: key file root-only, 20/min + 300/day cap, per-URL cache, singleflight
   coingecko.py  one CoinGecko client: same pattern
      v
pro-api.coinmarketcap.com      pro-api.coingecko.com
```
- Keys live only on the server, sent only as request headers; never logged or returned.
- Nothing blocks a screen: coin-page facts come from memory, a miss queues one background fetch.
- Automatic switch-off: no key, three 401s in a row, or a kill switch hides every CMC surface; the app
  looks exactly as it did before. Installing a new key turns it back on with no deploy.

## Keys and setup
`.env.example` names the two keys: `CMC_API_KEY` and `COINGECKO_API_KEY`. In production each key is a
root-only file on the server (`/etc/memehuntr/cmc.key`, `/etc/memehuntr/coingecko.key`), so it never sits in
the process environment or a repo. To run locally, write each key to a file and point the module at it:
```
printf '%s' "$CMC_API_KEY" > /tmp/cmc.key        && export MEMEHUNTR_CMC_KEY_FILE=/tmp/cmc.key
printf '%s' "$COINGECKO_API_KEY" > /tmp/cg.key   && export MEMEHUNTR_CG_KEY_FILE=/tmp/cg.key
cd server && python -c "import cmc, json; print(json.dumps(cmc.pulse(), indent=1))"
```

## Run the tests
```
cd server && python -m pytest -q     # offline, no key needed
```
`server/` modules are drop-ins for a Python HTTP server; `docs/integration-snippets.md` shows the hooks
MemeHuntr uses (route, app config flag, coin payload, CORS). `coingecko.py` optionally calls a few private
MemeHuntr modules (`mh_ssl`, `mh_cache`, `push_notify`, `coin_names`) for TLS context, request priority,
owner alerts and a name cache. Every call is wrapped and falls back cleanly when they are absent.
`web/` files are React + TypeScript components and the client helpers they use (`../lib/api`, `../lib/format`,
`../lib/poll` are small app utilities not included here).

Built by XII Studios LLC. Data: CoinMarketCap, CoinGecko.
