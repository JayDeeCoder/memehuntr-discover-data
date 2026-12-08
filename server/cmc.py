"""cmc.py: the ONE CoinMarketCap API client for this process (CMC 2026-12-08, v2).

CoinMarketCap wired into surfaces MemeHuntr already has, next to CoinGecko
(coingecko.py), so a trader sees two independent sources side by side:

  * Discover > Trending header: CMC Fear and Greed (with a 30 day trend),
    total crypto market cap and its 24h move, BTC dominance, and one plain
    sentence on what the mood means for trade size  (/api/cmc/pulse).
  * Coin page, Safety check > Market read: a CROSS-CHECK. For any Solana mint
    CoinMarketCap tracks, /api/coin gains a `cmc` block: CMC rank, name and
    symbol, CMC price, market cap, 24h volume and change, and the gap in %
    between CMC's price / market cap and ours (onchain tape + CoinGecko). A
    big gap or a symbol that differs is a warning before a buy (wrong pool,
    impostor token, stale feed).
  * Long-tail index: every Solana token CoinMarketCap lists, mapped mint ->
    CMC id from /v1/cryptocurrency/map (refreshed daily, a few credits).

KEY. /etc/memehuntr/cmc.key (root 0600; MEMEHUNTR_CMC_KEY_FILE overrides).
Sent ONLY from this server, ONLY as X-CMC_PRO_API_KEY, ONLY to
https://pro-api.coinmarketcap.com. Never logged, never returned, never written
elsewhere. Re-read when the file changes: installing a key needs no restart.

SWITCH-OFF. CMC surfaces hide (cmc_enabled false) when MEMEHUNTR_CMC=0
("off"), no key ("no_key"), or 3 consecutive 401s ("auth"; a new key resets).
A 403 plan refusal (error 1006) parks that endpoint 6 h, never an auth strike.

BUDGET. Free Basic: 10,000 credits/month, 30 calls/min. Defaults:
  MEMEHUNTR_CMC_PER_MIN 20, MEMEHUNTR_CMC_DAILY_CAP 300 (~9k/month), persisted.
Cache per URL: pulse 15 min, F&G history 6 h, map 24 h, quotes 5 min (batched
up to 100 ids a call). Stale copies served when a call can't be made; one
fetch per URL in flight. The coin page never waits on CMC: a miss queues one
background fetch and the next poll carries it.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque

log = logging.getLogger("cmc")

BASE = os.getenv("MEMEHUNTR_CMC_BASE", "https://pro-api.coinmarketcap.com").rstrip("/")
KEY_FILE = os.getenv("MEMEHUNTR_CMC_KEY_FILE", "/etc/memehuntr/cmc.key")
PER_MIN = int(float(os.getenv("MEMEHUNTR_CMC_PER_MIN", "20") or 20))
DAILY_CAP = int(float(os.getenv("MEMEHUNTR_CMC_DAILY_CAP", "300") or 300))
AUTH_STRIKES = 3
PLAN_PARK_S = 6 * 3600

_HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.getenv("MEMEHUNTR_CMC_DATA_DIR", os.path.join(_HERE, "data"))
STATE_FILE = os.path.join(DATA_DIR, "cmc_state.json")
INDEX_FILE = os.path.join(DATA_DIR, "cmc_sol_index.json")

TTL_FNG = 900.0
TTL_FNG_HIST = 6 * 3600.0
TTL_GLOBAL = 900.0
TTL_MAP = 24 * 3600.0
TTL_QUOTE = 300.0
MAP_PAGES = int(float(os.getenv("MEMEHUNTR_CMC_MAP_PAGES", "4") or 4))   # 5,000 coins a page

ATTRIBUTION = "Data: CoinMarketCap"
ATTRIBUTION_URL = "https://coinmarketcap.com/api/"

EP_FNG = "/v3/fear-and-greed/latest"
EP_FNG_HIST = "/v3/fear-and-greed/historical"
EP_GLOBAL = "/v1/global-metrics/quotes/latest"
EP_MAP = "/v1/cryptocurrency/map"
EP_QUOTES = "/v2/cryptocurrency/quotes/latest"
ENDPOINTS = [EP_FNG, EP_FNG_HIST, EP_GLOBAL, EP_MAP, EP_QUOTES]

SOL_MINT = "So11111111111111111111111111111111111111112"

_lock = threading.RLock()
_cache: dict = {}            # url -> (ts, body)
_flights: dict = {}          # url -> Event
_win = deque()
_parked: dict = {}           # path -> until_ts
_key_state = {"mtime": None, "key": ""}
_state = {"day": "", "day_calls": 0, "strikes": 0, "credits_today": 0,
          "last_ok": 0, "last_err": "", "loaded": False, "dirty": False}
_stats = {"calls": 0, "cache_hits": 0, "stale_served": 0, "errors": 0,
          "refused_budget": 0, "refused_off": 0, "http_429": 0, "plan_refused": 0}
_PERSIST = ("day", "day_calls", "strikes", "credits_today", "last_ok", "last_err")


def _now() -> float:
    return time.time()


def _today() -> str:
    return time.strftime("%Y-%m-%d", time.gmtime())


# ── state ───────────────────────────────────────────────────────────────────
def _load_state() -> None:
    if _state["loaded"]:
        return
    _state["loaded"] = True
    try:
        with open(STATE_FILE) as fh:
            d = json.load(fh)
        for k in _PERSIST:
            if k in d:
                _state[k] = d[k]
    except (OSError, ValueError):
        pass


def _atomic_json(path: str, obj) -> None:
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(obj, fh)
        os.replace(tmp, path)
    except OSError as e:
        log.debug(f"cmc write {os.path.basename(path)}: {type(e).__name__}")


def _save_state() -> None:
    with _lock:
        if not _state.get("dirty"):
            return
        _state["dirty"] = False
        snap = {k: _state[k] for k in _PERSIST}
    _atomic_json(STATE_FILE, snap)


def _key() -> str:
    """The key, re-read when the file changes. Never logged or returned."""
    try:
        mt = os.stat(KEY_FILE).st_mtime_ns
    except OSError:
        _key_state.update(mtime=None, key="")
        return ""
    if mt != _key_state["mtime"]:
        try:
            with open(KEY_FILE) as fh:
                k = fh.read().strip()
        except OSError:
            k = ""
        _key_state.update(mtime=mt, key=k)
        with _lock:
            _load_state()
            _state["strikes"] = 0
            _state["dirty"] = True
    return _key_state["key"]


def status() -> tuple:
    """(enabled, reason). reason: ok | off | no_key | auth."""
    if os.getenv("MEMEHUNTR_CMC", "1").strip().lower() in ("0", "false", "off", "no"):
        return False, "off"
    if not _key():
        return False, "no_key"
    with _lock:
        _load_state()
        if int(_state.get("strikes") or 0) >= AUTH_STRIKES:
            return False, "auth"
    return True, "ok"


def enabled() -> bool:
    return status()[0]


# ── budget ──────────────────────────────────────────────────────────────────
def _take() -> bool:
    now = _now()
    with _lock:
        _load_state()
        if _state.get("day") != _today():
            _state.update(day=_today(), day_calls=0, credits_today=0, dirty=True)
        while _win and now - _win[0] > 60:
            _win.popleft()
        if len(_win) >= PER_MIN or int(_state["day_calls"]) >= DAILY_CAP:
            _stats["refused_budget"] += 1
            return False
        _win.append(now)
        _state["day_calls"] = int(_state["day_calls"]) + 1
        _state["dirty"] = True
    return True


def _ctx():
    try:
        return __import__("mh_ssl").ctx()
    except Exception:
        import ssl
        return ssl.create_default_context()


# ── transport ───────────────────────────────────────────────────────────────
def _url(path: str, params: dict = None) -> str:
    q = ""
    if params:
        q = "?" + urllib.parse.urlencode({k: v for k, v in sorted(params.items()) if v is not None and v != ""})
    return BASE + "/" + path.lstrip("/") + q


def _http(url: str, path: str, timeout: float):
    req = urllib.request.Request(url, headers={
        "X-CMC_PRO_API_KEY": _key(), "Accept": "application/json",
        "User-Agent": "MemeHuntr/1.0 (+https://memehuntr.fun)"})
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=_ctx()) as r:
            body = json.loads(r.read() or b"{}")
        credits = int(((body or {}).get("status") or {}).get("credit_count") or 0)
        with _lock:
            _stats["calls"] += 1
            _state.update(strikes=0, last_ok=int(_now()), dirty=True)
            _state["credits_today"] = int(_state.get("credits_today") or 0) + credits
        return 200, body
    except urllib.error.HTTPError as e:
        code = int(getattr(e, "code", 0) or 0)
        err_code, etxt = 0, ""
        try:
            raw = e.read() or b""
            etxt = raw[:400].decode("utf-8", "replace").lower()
            err_code = int(((json.loads(raw) or {}).get("status") or {}).get("error_code") or 0)
        except Exception:
            pass
        try:
            e.close()
        except Exception:
            pass
        plan_refusal = err_code == 1006 or "plan" in etxt or "upgrade" in etxt
        with _lock:
            _stats["errors"] += 1
            _state["last_err"] = f"HTTP {code}" + (f" ({err_code})" if err_code else "")
            _state["dirty"] = True
            if code == 403 and plan_refusal:
                _stats["plan_refused"] += 1
                _parked[path] = _now() + PLAN_PARK_S
            elif code == 401:
                _state["strikes"] = int(_state.get("strikes") or 0) + 1
                if _state["strikes"] >= AUTH_STRIKES:
                    log.warning("CMC SWITCH-OFF (auth): key refused 3 times; CMC surfaces hidden until a new key")
            if code == 429:
                _stats["http_429"] += 1
        return code, None
    except Exception as e:
        with _lock:
            _stats["errors"] += 1
            _state["last_err"] = type(e).__name__
        return 0, None


def parked(path: str) -> bool:
    with _lock:
        until = _parked.get(path) or 0
    return _now() < until


def get(path: str, params: dict = None, *, ttl: float = 900.0, timeout: float = 8.0):
    """GET a CoinMarketCap path as JSON, or None. Serves a cached copy of any
    age whenever a live call cannot or must not be made."""
    url = _url(path, params)
    on, _why = status()
    with _lock:
        hit = _cache.get(url)
    if not on:
        _stats["refused_off"] += 1
        return None
    if hit and _now() - hit[0] < ttl:
        _stats["cache_hits"] += 1
        return hit[1]
    if parked(path):
        return hit[1] if hit else None
    with _lock:
        ev = _flights.get(url)
        leader = ev is None
        if leader:
            ev = threading.Event()
            _flights[url] = ev
    if not leader:
        ev.wait(min(timeout, 10.0))
        with _lock:
            hit2 = _cache.get(url)
        return hit2[1] if hit2 else (hit[1] if hit else None)
    try:
        if not _take():
            if hit:
                _stats["stale_served"] += 1
                return hit[1]
            return None
        code, body = _http(url, path, timeout)
        if code == 200 and body is not None:
            with _lock:
                _cache[url] = (_now(), body)
            return body
        if hit:
            _stats["stale_served"] += 1
            return hit[1]
        return None
    finally:
        with _lock:
            _flights.pop(url, None)
        ev.set()
        _save_state()


def _f(v):
    try:
        x = float(v)
        return x if x == x else None
    except (TypeError, ValueError):
        return None


def _off(extra: dict = None) -> dict:
    on, why = status()
    d = {"ok": False, "cmc_enabled": on, "reason": why, "attribution": ATTRIBUTION}
    d.update(extra or {})
    return d


# ── market pulse (Discover > Trending header) ───────────────────────────────
def fear_greed() -> dict:
    if not enabled():
        return _off()
    latest = (get(EP_FNG, ttl=TTL_FNG) or {}).get("data") or {}
    hist = (get(EP_FNG_HIST, {"limit": 30}, ttl=TTL_FNG_HIST) or {}).get("data") or []
    points = []
    for h in hist if isinstance(hist, list) else []:
        v = _f(h.get("value"))
        if v is not None:
            points.append({"t": int(_f(h.get("timestamp")) or 0), "v": v, "label": h.get("value_classification") or ""})
    points.sort(key=lambda p: p["t"])
    val = _f(latest.get("value"))
    if val is None and points:
        val = points[-1]["v"]
    return {"ok": val is not None, "value": val,
            "label": latest.get("value_classification") or (points[-1]["label"] if points else ""),
            "updated": latest.get("update_time") or "", "history": points}


def global_metrics() -> dict:
    if not enabled():
        return _off()
    d = (get(EP_GLOBAL, ttl=TTL_GLOBAL) or {}).get("data") or {}
    q = ((d.get("quote") or {}).get("USD") or {})
    return {"ok": bool(d),
            "total_mc": _f(q.get("total_market_cap")),
            "total_mc_chg_24h": _f(q.get("total_market_cap_yesterday_percentage_change")),
            "total_vol_24h": _f(q.get("total_volume_24h")),
            "total_vol_chg_24h": _f(q.get("total_volume_24h_yesterday_percentage_change")),
            "btc_dom": _f(d.get("btc_dominance")),
            "btc_dom_chg_24h": _f(d.get("btc_dominance_24h_percentage_change")),
            "eth_dom": _f(d.get("eth_dominance")),
            "active_coins": d.get("active_cryptocurrencies")}


def sentiment_line(fng: dict, glob: dict) -> str:
    """One plain sentence a trader reads before sizing a trade."""
    v = fng.get("value")
    if v is None:
        return ""
    mood = ("extreme fear" if v < 25 else "fear" if v < 45 else "neutral" if v <= 55
            else "greed" if v <= 75 else "extreme greed")
    mc = glob.get("total_mc_chg_24h")
    drift = "" if mc is None else f", total market cap {'up' if mc >= 0 else 'down'} {abs(mc):.1f}% in 24h"
    if v < 25:
        tip = "Bounces are common here. Size small and take profit fast."
    elif v > 75:
        tip = "Tops form in greed. Keep stops tight on new entries."
    else:
        tip = "No extreme either way. The coin's own chart matters most."
    return f"Market is in {mood} ({int(round(v))}/100){drift}. {tip}"


def pulse() -> dict:
    if not enabled():
        return _off()
    fng, glob = fear_greed(), global_metrics()
    return {"ok": bool(fng.get("ok") or glob.get("ok")), "cmc_enabled": True, "fng": fng, "global": glob,
            "line": sentiment_line(fng, glob), "endpoints": [EP_FNG, EP_FNG_HIST, EP_GLOBAL],
            "attribution": ATTRIBUTION, "attribution_url": ATTRIBUTION_URL, "as_of": int(_now())}


# ── Solana long-tail index: mint -> CMC id ──────────────────────────────────
_idx = {"ts": 0.0, "by_mint": {}, "loaded": False, "building": False}


def _index_from_map(docs) -> dict:
    out = {}
    for doc in docs:
        for c in (doc or {}).get("data") or []:
            if not isinstance(c, dict):
                continue
            plat = c.get("platform") or {}
            mint = ""
            if (plat.get("slug") or "").lower() == "solana" and plat.get("token_address"):
                mint = str(plat["token_address"]).strip()
            elif (c.get("slug") or "") == "solana":
                mint = SOL_MINT
            if not mint or not c.get("id"):
                continue
            prev = out.get(mint)
            rank = c.get("rank")
            # several CMC entries can name one mint (bridged copies); keep the best ranked
            if prev and (prev.get("rank") or 1e9) <= (rank or 1e9):
                continue
            out[mint] = {"id": int(c["id"]), "symbol": c.get("symbol") or "", "name": c.get("name") or "",
                         "slug": c.get("slug") or "", "rank": rank}
    return out


def _load_index_file() -> None:
    if _idx["loaded"]:
        return
    _idx["loaded"] = True
    try:
        with open(INDEX_FILE) as fh:
            d = json.load(fh)
        if isinstance(d.get("by_mint"), dict):
            _idx.update(ts=float(d.get("ts") or 0), by_mint=d["by_mint"])
    except (OSError, ValueError):
        pass


def _build_index() -> None:
    try:
        docs = []
        for page in range(MAP_PAGES):
            doc = get(EP_MAP, {"listing_status": "active", "start": 1 + page * 5000, "limit": 5000,
                               "sort": "cmc_rank", "aux": "platform"}, ttl=TTL_MAP, timeout=20.0)
            if not doc:
                break
            docs.append(doc)
            if len(doc.get("data") or []) < 5000:
                break
        by_mint = _index_from_map(docs)
        if by_mint:
            with _lock:
                _idx.update(ts=_now(), by_mint=by_mint)
            _atomic_json(INDEX_FILE, {"ts": _idx["ts"], "by_mint": by_mint})
            log.info(f"cmc sol index: {len(by_mint)} Solana mints")
    finally:
        _idx["building"] = False


def sol_index() -> dict:
    """mint -> {id, symbol, name, slug, rank}; refreshed in the background once a day."""
    with _lock:
        _load_index_file()
        due = _now() - _idx["ts"] > TTL_MAP
        if due and enabled() and not _idx["building"]:
            _idx["building"] = True
            threading.Thread(target=_build_index, name="cmc-index", daemon=True).start()
        return _idx["by_mint"]


# ── coin cross-check (coin page, Market read) ───────────────────────────────
_q_pending: set = set()
_q_res: dict = {}            # cmc id -> (ts, quote dict | None)
_q_thread = {"t": None}


def _quote_worker() -> None:
    while True:
        time.sleep(0.5)
        with _lock:
            ids = sorted(_q_pending)[:100]
        if not ids:
            continue
        doc = get(EP_QUOTES, {"id": ",".join(str(i) for i in ids), "convert": "USD"}, ttl=TTL_QUOTE) if enabled() else None
        data = (doc or {}).get("data") or {}
        now = _now()
        with _lock:
            for i in ids:
                c = data.get(str(i))
                if isinstance(c, list):
                    c = c[0] if c else None
                q = (((c or {}).get("quote") or {}).get("USD") or {})
                _q_res[i] = (now, {
                    "rank": (c or {}).get("cmc_rank"),
                    "price": _f(q.get("price")),
                    "chg_1h": _f(q.get("percent_change_1h")),
                    "chg_24h": _f(q.get("percent_change_24h")),
                    "vol_24h": _f(q.get("volume_24h")),
                    "mc": _f(q.get("market_cap")) or _f(q.get("fully_diluted_market_cap")),
                    "fdv": _f(q.get("fully_diluted_market_cap")),
                } if c else None)
                _q_pending.discard(i)
        time.sleep(1.5)


def _want_quote(cid: int):
    """Cached quote for a CMC id, or None; a miss or stale entry queues one
    background batch fetch."""
    with _lock:
        hit = _q_res.get(cid)
        if not hit or _now() - hit[0] > TTL_QUOTE:
            _q_pending.add(cid)
            if not _q_thread["t"] or not _q_thread["t"].is_alive():
                _q_thread["t"] = threading.Thread(target=_quote_worker, name="cmc-quotes", daemon=True)
                _q_thread["t"].start()
        return hit[1] if hit else None


def _gap(ours, theirs):
    if not ours or not theirs:
        return None
    return round((ours - theirs) / theirs * 100.0, 2)


def _norm(s: str) -> str:
    return "".join(ch for ch in (s or "").lower() if ch.isalnum())


def coin_check(mint: str, ours: dict = None):
    """The cross-check block for one mint, from memory only. None while CMC is
    off or the index is not built yet; {"listed": False} when CMC does not
    track the mint."""
    if not mint or not enabled():
        return None
    idx = sol_index()
    if not idx:
        return None
    meta = idx.get(mint)
    if not meta:
        return {"listed": False}
    out = {"listed": True, "id": meta["id"], "symbol": meta.get("symbol"), "name": meta.get("name"),
           "rank": meta.get("rank"), "url": f"https://coinmarketcap.com/currencies/{meta.get('slug')}/"}
    q = _want_quote(int(meta["id"]))
    if q:
        out.update({k: v for k, v in q.items() if v is not None})
    ours = ours or {}
    out["price_gap_pct"] = _gap(_f(ours.get("price")), out.get("price"))
    out["mc_gap_pct"] = _gap(_f(ours.get("mc")), out.get("mc"))
    osym = _norm(ours.get("symbol"))
    out["symbol_match"] = (not osym) or osym == _norm(meta.get("symbol"))
    out["as_of"] = int(_now())
    return out


def attach_coin(r):
    """Fold the CMC cross-check into an /api/coin payload as `cmc`."""
    if not isinstance(r, dict) or r.get("error"):
        return r
    if (r.get("chain") or "solana") != "solana":
        return r
    c = coin_check(r.get("mint") or "", r)
    if c is None:
        return r
    r = dict(r)
    r["cmc"] = c
    return r


# ── health / config / routes ────────────────────────────────────────────────
def health() -> dict:
    on, why = status()
    with _lock:
        _load_state()
        return {"cmc_enabled": on, "reason": why, "key_installed": bool(_key_state.get("key")),
                "auth_strikes": int(_state.get("strikes") or 0),
                "today": {"calls": int(_state.get("day_calls") or 0), "cap": DAILY_CAP,
                          "credits": int(_state.get("credits_today") or 0)},
                "per_min": {"used": len(_win), "cap": PER_MIN},
                "parked": sorted(p for p, t in _parked.items() if t > _now()),
                "sol_index": {"mints": len(_idx["by_mint"]),
                              "age_s": int(_now() - _idx["ts"]) if _idx["ts"] else None},
                "last_ok": int(_state.get("last_ok") or 0), "last_err": _state.get("last_err") or "",
                "endpoints": ENDPOINTS, "cached_urls": len(_cache), **dict(_stats)}


def app_config_fields() -> dict:
    on, why = status()
    return {"cmc_enabled": on, "cmc": {"enabled": on, "reason": why, "attribution": ATTRIBUTION}}


def _q1(q, k, d=""):
    v = (q or {}).get(k)
    if isinstance(v, list):
        return (v[0] if v else d) or d
    return v or d


def api(path: str, q: dict) -> dict:
    """GET /api/cmc/<what>. Public, cached, read only."""
    what = path[len("/api/cmc/"):].strip("/").split("/")[0]
    if what == "pulse":
        return pulse()
    if what == "coin":
        if not enabled():
            return _off()
        mint = _q1(q, "mint")
        c = coin_check(mint)
        return {"ok": c is not None, "cmc_enabled": True, "mint": mint, "cmc": c,
                "endpoints": [EP_MAP, EP_QUOTES]}
    if what == "health":
        return health()
    return {"ok": False, "error": "unknown cmc route", "routes": ["pulse", "coin?mint=", "health"]}
