# Integration snippets (MemeHuntr API server)

Each hook is tagged `# CMC 2026-12-08` in the private server.

1. Public read path list:
```python
"/api/radar/",   # CoinGecko boards
"/api/cmc/",     # CoinMarketCap pulse, coin cross-check, health
```

2. Route:
```python
if path.startswith("/api/radar/"):
    import coingecko as _cgm
    return _cgm.api(path, q or {})
if path.startswith("/api/cmc/"):
    import cmc as _cmc
    return _cmc.api(path, q or {})
```

3. App config flags (clients show or hide each source):
```python
_cfg.update(coingecko.app_config_fields())   # cg_enabled + attribution
_cfg.update(cmc.app_config_fields())         # cmc_enabled + attribution
```

4. Coin payload (`/api/coin`), memory only, never blocks:
```python
r = coingecko.attach_coin(r)   # GT score, FDV, pools, holders, tail grade
r = cmc.attach_coin(r)         # `cmc` cross-check block
```

5. CORS: `/api/radar/` and `/api/cmc/` are allowed cross-origin for the web app.

Web: `<CmcPulseStrip />` sits directly above `<CgTfChips />` on Discover > Trending;
`{cmcOn && d.cmc && <CmcCrossCheck cmc={d.cmc} />}` sits under CoinGecko's Market read in Safety check.
