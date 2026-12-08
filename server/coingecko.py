"""coingecko.py: the ONE CoinGecko Pro API client for this process (CG 2026-12-03).

MemeHuntr's long-tail data layer. Every CoinGecko call in the box goes through
here, so there is one key, one rate limiter, one response cache and one switch.

KEY. Read from /etc/memehuntr/coingecko.key (root 0600; MEMEHUNTR_CG_KEY_FILE
overrides the path). It is sent ONLY from this server, ONLY as the
x-cg-pro-api-key header, ONLY to https://pro-api.coingecko.com/api/v3. It is
never logged, never returned by any route, never written anywhere else. The
file is re-read when its mtime changes, so installing a key takes effect on
the next call (the install command also restarts the service).

SWITCH-OFF. CoinGecko calls stop, and every consumer falls back to the source
it used before this module existed, when any of these holds:
  * MEMEHUNTR_COINGECKO=0                          (kill switch)
  * no key file / empty key                        (reason "no_key")
  * now is past MEMEHUNTR_CG_KEY_EXPIRES           (default 2026-12-31T23:59:59-08:00)
  * 3 consecutive 401/403 answers                  (reason "auth"; a new key file resets it)
The first time the switch flips for "expired" or "auth" a one-time admin notice
is logged at WARNING and pushed to the owner (push_notify.send_owner). The flag
is exposed as cg_enabled in /api/app_config and in every /api/radar/* answer.

BUDGET. Analyst plan: 500 calls/min, 500k calls/month. Defaults stay well under:
  MEMEHUNTR_CG_PER_MIN      250    all lanes, sliding 60 s window
  MEMEHUNTR_CG_DAILY_CAP    15000  calls per UTC day (~450k/month), persisted
  MEMEHUNTR_CG_BG_SHARE     0.5    share of the daily cap background work may use
  MEMEHUNTR_CG_BG_PER_MIN   12     background calls per minute
"Interactive" means a person is waiting on a screen (mh_cache ambient deadline
set); background means warmers, resolvers and overflow. Every answer is cached
per URL with a TTL chosen by the caller, a stale copy is served whenever a live
call cannot or must not be made, and concurrent identical calls ride one fetch.

TAIL GRADE (documented in tail_grade below). Every board row carries
tail = {grade: Fragile|Watch|Active|Deep, score: 0-100, parts}.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime, timezone

log = logging.getLogger("coingecko")

BASE = os.getenv("MEMEHUNTR_CG_BASE", "https://pro-api.coingecko.com/api/v3").rstrip("/")
GT_FREE = "https://api.geckoterminal.com/api/v2"
KEY_FILE = os.getenv("MEMEHUNTR_CG_KEY_FILE", "/etc/memehuntr/coingecko.key")
EXPIRES_RAW = os.getenv("MEMEHUNTR_CG_KEY_EXPIRES", "2026-12-31T23:59:59-08:00")
PER_MIN = int(float(os.getenv("MEMEHUNTR_CG_PER_MIN", "250") or 250))
DAILY_CAP = int(float(os.getenv("MEMEHUNTR_CG_DAILY_CAP", "15000") or 15000))
BG_SHARE = float(os.getenv("MEMEHUNTR_CG_BG_SHARE", "0.5") or 0.5)
BG_PER_MIN = int(float(os.getenv("MEMEHUNTR_CG_BG_PER_MIN", "12") or 12))
AUTH_STRIKES = 3
OWNER = os.getenv("MEMEHUNTR_CG_OWNER", "")
NET = "solana"

_HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.getenv("MEMEHUNTR_CG_DATA_DIR", os.path.join(_HERE, "data"))
STATE_FILE = os.path.join(DATA_DIR, "cg_state.json")
NEW_POOLS_FILE = os.path.join(DATA_DIR, "cg_new_pools.json")

# Quote/base assets that are never "the coin" on a Solana pool.
QUOTES = {
    "So11111111111111111111111111111111111111112",   # wSOL
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
    "USD1ttGY1N17NEEHLmELoaybftRBUSErhqYiQzvEmuB",   # USD1
}

_lock = threading.RLock()
_cache: dict = {}            # url -> (ts, body)
_CACHE_MAX = 3000
_flights: dict = {}          # url -> threading.Event
_win_all: deque = deque()    # call timestamps, last 60 s
_win_bg: deque = deque()
_stats = {"calls": 0, "cache_hits": 0, "stale_served": 0, "errors": 0, "http_429": 0,
          "refused_budget": 0, "refused_off": 0, "mirror_ok": 0, "mirror_miss": 0,
          "identity_batches": 0, "identity_hits": 0}
_key_state = {"mtime": None, "key": "", "fp": ""}
_state = {"loaded": False, "day": "", "day_calls": 0, "day_bg": 0, "strikes": 0,
          "auth_fp": "", "notices": {}, "last_ok": 0, "last_err": "", "dirty": False,
          "saved_at": 0.0}


# ── time / config ───────────────────────────────────────────────────────────
def _parse_expiry(raw: str) -> float:
    try:
        return datetime.fromisoformat(raw.strip().replace("Z", "+00:00")).timestamp()
    except Exception:
        log.warning("MEMEHUNTR_CG_KEY_EXPIRES unparseable, using 2026-12-31T23:59:59-08:00")
        return datetime.fromisoformat("2026-12-31T23:59:59-08:00").timestamp()


EXPIRES_AT = _parse_expiry(EXPIRES_RAW)


def _now() -> float:
    return time.time()


def _today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


# ── persisted state (usage counter, strikes, one-time notices) ─────────────
def _load_state() -> None:
    if _state["loaded"]:
        return
    _state["loaded"] = True
    try:
        with open(STATE_FILE) as fh:
            d = json.load(fh)
        if isinstance(d, dict):
            for k in ("day", "day_calls", "day_bg", "strikes", "auth_fp", "notices", "last_ok"):
                if k in d:
                    _state[k] = d[k]
    except FileNotFoundError:
        pass
    except Exception as e:
        log.warning(f"cg state unreadable: {type(e).__name__}")


def _save_state(force: bool = False) -> None:
    if not force and (not _state["dirty"] or _now() - _state["saved_at"] < 30):
        return
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = STATE_FILE + f".tmp{os.getpid()}"
        with open(tmp, "w") as fh:
            json.dump({k: _state[k] for k in ("day", "day_calls", "day_bg", "strikes",
                                               "auth_fp", "notices", "last_ok")}, fh)
        os.replace(tmp, STATE_FILE)
        _state["dirty"] = False
        _state["saved_at"] = _now()
    except Exception as e:
        log.debug(f"cg state save: {type(e).__name__}")


# ── key ─────────────────────────────────────────────────────────────────────
def _key() -> str:
    """The key, re-read when the file changes. Never logged or returned."""
    try:
        mt = os.stat(KEY_FILE).st_mtime_ns
    except OSError:
        _key_state.update(mtime=None, key="", fp="")
        return ""
    if mt != _key_state["mtime"]:
        try:
            with open(KEY_FILE) as fh:
                k = fh.read().strip()
        except OSError:
            k = ""
        fp = hashlib.sha256(k.encode()).hexdigest()[:12] if k else ""
        _key_state.update(mtime=mt, key=k, fp=fp)
        with _lock:
            _load_state()
            if fp and fp != _state.get("auth_fp"):
                # a new key starts with a clean slate
                _state["strikes"] = 0
                _state["auth_fp"] = fp
                _state["dirty"] = True
    return _key_state["key"]


def status() -> tuple:
    """(enabled, reason). reason: ok | off | no_key | expired | auth."""
    if os.getenv("MEMEHUNTR_COINGECKO", "1").strip().lower() in ("0", "false", "off", "no"):
        return False, "off"
    if not _key():
        return False, "no_key"
    if _now() >= EXPIRES_AT:
        _notice_once("expired", "CoinGecko key expired",
                     "The CoinGecko Analyst key passed its expiry. CoinGecko calls are off; "
                     "boards and coin pages are back on their previous sources.")
        return False, "expired"
    with _lock:
        _load_state()
        if int(_state.get("strikes") or 0) >= AUTH_STRIKES:
            return False, "auth"
    return True, "ok"


def enabled() -> bool:
    return status()[0]


def _notice_once(kind: str, title: str, body: str) -> None:
    """One admin notice per (kind, key fingerprint), ever."""
    with _lock:
        _load_state()
        tag = f"{kind}:{_key_state.get('fp') or '-'}"
        if (_state.get("notices") or {}).get(tag):
            return
        _state.setdefault("notices", {})[tag] = int(_now())
        _state["dirty"] = True
        _save_state(force=True)
    log.warning(f"COINGECKO SWITCH-OFF ({kind}): {body}")
    try:
        import push_notify
        push_notify.send_owner(OWNER, title, body, {"kind": "admin_notice", "what": "coingecko_" + kind})
    except Exception as e:
        log.debug(f"cg notice push: {type(e).__name__}")


# ── budget ──────────────────────────────────────────────────────────────────
def _roll_day() -> None:
    d = _today()
    if _state.get("day") != d:
        _state.update(day=d, day_calls=0, day_bg=0, dirty=True)


def _take(lane: str) -> bool:
    """Spend one call in `lane` ('ui' or 'bg'). Never waits."""
    now = _now()
    with _lock:
        _load_state()
        _roll_day()
        while _win_all and now - _win_all[0] > 60:
            _win_all.popleft()
        while _win_bg and now - _win_bg[0] > 60:
            _win_bg.popleft()
        if len(_win_all) >= PER_MIN or int(_state["day_calls"]) >= DAILY_CAP:
            _stats["refused_budget"] += 1
            return False
        if lane == "bg":
            if len(_win_bg) >= BG_PER_MIN or int(_state["day_bg"]) >= int(DAILY_CAP * BG_SHARE):
                _stats["refused_budget"] += 1
                return False
            _win_bg.append(now)
            _state["day_bg"] = int(_state["day_bg"]) + 1
        _win_all.append(now)
        _state["day_calls"] = int(_state["day_calls"]) + 1
        _state["dirty"] = True
    return True


def _lane(lane: str = None) -> str:
    if lane in ("ui", "bg"):
        return lane
    try:
        import mh_cache
        return "ui" if mh_cache.interactive() else "bg"
    except Exception:
        return "bg"


def _timeout(cap: float) -> float:
    try:
        import mh_cache
        return mh_cache.io_timeout(cap)
    except ImportError:
        return cap


def _ctx():
    try:
        return __import__("mh_ssl").ctx()
    except Exception:
        import ssl
        return ssl.create_default_context()


# ── transport ───────────────────────────────────────────────────────────────
def _url(path: str, params: dict = None) -> str:
    path = "/" + path.lstrip("/")
    q = ""
    if params:
        q = "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None and v != ""})
    return BASE + path + q


def _cache_put(url: str, body) -> None:
    with _lock:
        _cache[url] = (_now(), body)
        if len(_cache) > _CACHE_MAX:
            for k in sorted(_cache, key=lambda k: _cache[k][0])[: _CACHE_MAX // 5]:
                _cache.pop(k, None)


def _http(url: str, timeout: float, core: bool = True):
    """One GET. Returns (status, body|None). A 401/403 counts as an auth strike
    only on a core endpoint (one every paid plan serves) and only when the
    answer is not a plan/access refusal: an endpoint a plan does not include
    must never switch the whole key off."""
    key = _key()
    req = urllib.request.Request(url, headers={
        "x-cg-pro-api-key": key, "Accept": "application/json",
        "User-Agent": "MemeHuntr/1.0 (+https://memehuntr.fun)"})
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=_ctx()) as r:
            body = json.loads(r.read() or b"{}")
        with _lock:
            _stats["calls"] += 1
            if _state.get("strikes"):
                _state["strikes"] = 0
            _state["last_ok"] = int(_now())
            _state["dirty"] = True
        return 200, body
    except urllib.error.HTTPError as e:
        code = int(getattr(e, "code", 0) or 0)
        etxt = ""
        try:
            etxt = (e.read() or b"")[:400].decode("utf-8", "replace").lower()
        except Exception:
            pass
        try:
            e.close()
        except Exception:
            pass
        plan_refusal = any(w in etxt for w in ("plan", "upgrade", "access to this endpoint", "not available"))
        with _lock:
            _stats["errors"] += 1
            _state["last_err"] = f"HTTP {code}"
            if code in (401, 403) and core and not plan_refusal:
                _state["strikes"] = int(_state.get("strikes") or 0) + 1
                _state["dirty"] = True
                tripped = _state["strikes"] >= AUTH_STRIKES
            else:
                tripped = False
            if code == 429:
                _stats["http_429"] += 1
        if tripped:
            _save_state(force=True)
            _notice_once("auth", "CoinGecko key refused",
                         f"CoinGecko answered {code} {AUTH_STRIKES} times in a row. CoinGecko calls are off; "
                         "boards and coin pages are back on their previous sources. Install a new key to resume.")
        return code, None
    except Exception as e:
        with _lock:
            _stats["errors"] += 1
            _state["last_err"] = type(e).__name__
        return 0, None


def get(path: str, params: dict = None, *, ttl: float = 60.0, lane: str = None,
        timeout: float = 8.0, stale_ok: bool = True, core: bool = True):
    """GET a CoinGecko path as JSON. None when switched off and nothing cached,
    or when the call failed with nothing cached. A cached body of any age is
    served whenever a live call cannot or must not be made."""
    url = _url(path, params)
    on, _why = status()
    now = _now()
    with _lock:
        hit = _cache.get(url)
    if not on:
        _stats["refused_off"] += 1
        return None
    if hit and now - hit[0] < ttl:
        _stats["cache_hits"] += 1
        return hit[1]
    # singleflight: one live call per URL at a time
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
        return hit2[1] if hit2 else (hit[1] if (hit and stale_ok) else None)
    try:
        if not _take(_lane(lane)):
            if hit and stale_ok:
                _stats["stale_served"] += 1
                return hit[1]
            return None
        try:
            to = _timeout(timeout)
        except Exception:
            return hit[1] if (hit and stale_ok) else None
        code, body = _http(url, to, core)
        _state["last_code"] = code
        if code == 200 and body is not None:
            _cache_put(url, body)
            return body
        if hit and stale_ok:
            _stats["stale_served"] += 1
            return hit[1]
        return None
    finally:
        with _lock:
            _flights.pop(url, None)
        ev.set()
        _save_state()


def cached_only(path: str, params: dict = None):
    with _lock:
        hit = _cache.get(_url(path, params))
    return hit[1] if hit else None


# ── GeckoTerminal mirror: the pro onchain API serves the same documents ────
def gt_mirror(gt_url: str, *, ttl: float = 30.0, lane: str = None, timeout: float = 10.0):
    """Answer a free-tier GeckoTerminal URL (api.geckoterminal.com/api/v2/...)
    from the CoinGecko onchain mirror (/onchain/...), same JSON:API document.
    Used by gecko_client and chains when the free tier is throttled or its
    shared budget is dry. None when off, over budget or failed: the caller
    then does exactly what it did before this module existed."""
    if not gt_url.startswith(GT_FREE + "/"):
        return None
    if not enabled():
        return None
    rest = gt_url[len(GT_FREE):]
    path, _, query = rest.partition("?")
    params = dict(urllib.parse.parse_qsl(query)) if query else None
    body = get("/onchain" + path, params, ttl=ttl, lane=lane, timeout=timeout)
    if body is None:
        _stats["mirror_miss"] += 1
    else:
        _stats["mirror_ok"] += 1
    return body


# ── helpers ─────────────────────────────────────────────────────────────────
def _f(v):
    try:
        if v is None or v == "":
            return None
        x = float(v)
        return x if x == x else None
    except (TypeError, ValueError):
        return None


def _i(v):
    x = _f(v)
    return int(x) if x is not None else None


def _epoch(iso):
    if not iso:
        return None
    try:
        return int(datetime.fromisoformat(str(iso).replace("Z", "+00:00")).timestamp())
    except Exception:
        return None


def _img(u):
    u = (u or "").strip()
    if not u or u.endswith("missing.png") or "missing_" in u:
        return ""
    return u


def _rel_id(rel) -> str:
    try:
        rid = (rel or {}).get("data", {}).get("id") or ""
    except AttributeError:
        return ""
    return rid.split("_", 1)[1] if "_" in rid else rid


def _included(doc) -> dict:
    out = {}
    for it in (doc or {}).get("included") or []:
        if isinstance(it, dict):
            out[it.get("id") or ""] = it
    return out


DEX_LABELS = {
    "pump-fun": "pump.fun", "pumpswap": "PumpSwap", "raydium": "Raydium", "raydium-clmm": "Raydium CLMM",
    "raydium-cpmm": "Raydium CPMM", "raydium-launchlab": "LaunchLab", "meteora": "Meteora",
    "meteora-damm-v2": "Meteora DAMM", "meteora-dbc": "Meteora DBC", "orca": "Orca",
    "fluxbeam": "FluxBeam", "lifinity-v2": "Lifinity", "boop-fun": "boop.fun",
    "believe": "Believe", "moonshot": "Moonshot", "heaven": "Heaven", "bonk-fun": "bonk.fun",
}


def dex_label(dex_id: str) -> str:
    return DEX_LABELS.get(dex_id or "", (dex_id or "").replace("-", " ").title())


def _is_pump(dex_id: str) -> bool:
    return (dex_id or "") in ("pump-fun", "pumpswap")


# ── TAIL GRADE ──────────────────────────────────────────────────────────────
def tail_grade(liq, vol24, age_h, top10_pct=None, traders24=None) -> dict:
    """How tradeable a long-tail coin is right now. 0-100, four parts:

      depth    0-30  pool liquidity, log scale: $5k -> 0, $500k+ -> 30
      activity 0-25  turnover = 24h volume / liquidity, log scale:
                     0.05x -> 0, 5x+ -> 25; above 15x it is churn, x0.6
      age      0-20  pool age, log scale: 1 h -> 0, 30 days+ -> 20
      spread   0-25  holder spread. With CoinGecko holder data:
                     top-10 share 90%+ -> 0, 30% or less -> 25.
                     Without it (board rows): unique 24h traders
                     (buyers + sellers) as the proxy, 20 -> 0, 2000+ -> 25.
                     Neither known: 10 (neutral).

    Grade: Deep >= 75, Active >= 55, Watch >= 35, else Fragile.
    Hard caps: liquidity under $10k is always Fragile; under $50k at most Watch.
    """
    import math

    def clamp(x):
        return max(0.0, min(1.0, x))

    liq = _f(liq) or 0.0
    vol24 = _f(vol24) or 0.0
    age_h = _f(age_h)
    depth = 30 * clamp(math.log10(liq / 5000) / 2) if liq > 0 else 0.0
    turn = (vol24 / liq) if liq > 0 else 0.0
    activity = 25 * clamp(math.log10(turn / 0.05) / 2) if turn > 0 else 0.0
    if turn > 15:
        activity *= 0.6
    age = 20 * clamp(math.log10(max(age_h, 1e-9)) / math.log10(720)) if age_h and age_h > 1 else 0.0
    t10 = _f(top10_pct)
    tr = _f(traders24)
    if t10 is not None:
        spread = 25 * clamp((90 - t10) / 60)
        spread_src = "holders"
    elif tr is not None and tr > 0:
        spread = 25 * clamp(math.log10(tr / 20) / 2)
        spread_src = "traders"
    else:
        spread = 10.0
        spread_src = "none"
    score = round(depth + activity + age + spread, 1)
    grade = "Deep" if score >= 75 else "Active" if score >= 55 else "Watch" if score >= 35 else "Fragile"
    order = ["Fragile", "Watch", "Active", "Deep"]
    if liq < 10_000:
        grade = "Fragile"
    elif liq < 50_000 and order.index(grade) > 1:
        grade = "Watch"
    return {"grade": grade, "score": score,
            "parts": {"depth": round(depth, 1), "activity": round(activity, 1), "age": round(age, 1),
                      "spread": round(spread, 1), "spread_src": spread_src,
                      "turnover": round(turn, 2)}}


# ── pool -> board row (the app's PoolRow shape) ─────────────────────────────
def pool_row(pool: dict, inc: dict, tf: str = "h24"):
    a = (pool or {}).get("attributes") or {}
    rel = (pool or {}).get("relationships") or {}
    base = _rel_id(rel.get("base_token"))
    quote = _rel_id(rel.get("quote_token"))
    if not base or base in QUOTES:
        return None
    tok = (inc.get(f"{NET}_{base}") or {}).get("attributes") or {}
    dex = _rel_id(rel.get("dex"))
    vol = a.get("volume_usd") or {}
    chg = a.get("price_change_percentage") or {}
    txs = a.get("transactions") or {}
    created = _epoch(a.get("pool_created_at"))
    age_min = (max(0.0, (_now() - created) / 60.0) if created else None)
    liq = _f(a.get("reserve_in_usd"))
    fdv = _f(a.get("fdv_usd"))
    mcap = _f(a.get("market_cap_usd"))
    t24 = txs.get("h24") or {}
    tw = txs.get(tf) or t24
    traders24 = (_i(t24.get("buyers")) or 0) + (_i(t24.get("sellers")) or 0)
    sym = (tok.get("symbol") or (a.get("name") or "").split(" / ")[0] or "").strip()[:20]
    row = {
        "chain": "solana", "chain_label": "Solana",
        "token": base, "pool": a.get("address") or "", "quote": quote,
        "ticker": sym, "name": (tok.get("name") or "")[:60],
        "image": _img(tok.get("image_url")),
        "price": _f(a.get("base_token_price_usd")),
        "mc": mcap if mcap else fdv, "mc_is_fdv": not bool(mcap), "fdv": fdv,
        "liquidity": liq,
        "vol_m5": _f(vol.get("m5")), "vol_h1": _f(vol.get("h1")),
        "vol_h6": _f(vol.get("h6")), "vol_h24": _f(vol.get("h24")),
        "change_m5": _f(chg.get("m5")), "change_h1": _f(chg.get("h1")),
        "change_h6": _f(chg.get("h6")), "change_h24": _f(chg.get("h24")),
        "buys": _i(tw.get("buys")) or 0, "sells": _i(tw.get("sells")) or 0,
        "buyers": _i(t24.get("buyers")), "sellers": _i(t24.get("sellers")),
        "age_min": round(age_min, 1) if age_min is not None else None,
        "created_at": created,
        "dex": dex, "launchpad": dex_label(dex),
        "src": "coingecko",
    }
    row["chg_tf"] = row.get(f"change_{tf}")
    row["vol_tf"] = row.get(f"vol_{tf}")
    row["tf"] = tf
    row["tail"] = tail_grade(liq, row["vol_h24"], (age_min / 60.0) if age_min is not None else None,
                             None, traders24 or None)
    return row


def _rows(doc, tf="h24", seen=None) -> list:
    inc = _included(doc)
    out = []
    seen = seen if seen is not None else set()
    for p in (doc or {}).get("data") or []:
        r = pool_row(p, inc, tf)
        if r and r["token"] not in seen:
            seen.add(r["token"])
            out.append(r)
    return out


_TF = {"5m": "m5", "1h": "h1", "6h": "h6", "24h": "h24"}


def _off(extra: dict = None) -> dict:
    on, why = status()
    d = {"ok": False, "cg_enabled": on, "reason": why, "rows": []}
    if extra:
        d.update(extra)
    return d


def _remember_identity(rows) -> None:
    """Every row we fetched teaches the shared identity stores its name and
    picture, so Intel/positions stop showing a mint fragment for these coins."""
    try:
        import coin_names
        for r in rows or []:
            coin_names.note_one(r["token"], r.get("ticker") or "", r.get("name") or "", r.get("image") or "")
    except Exception:
        pass


# ── boards ──────────────────────────────────────────────────────────────────
def trending(tf: str = "1h", pages: int = 2) -> dict:
    tf = tf if tf in _TF else "1h"
    if not enabled():
        return _off({"tf": tf})
    seen, rows = set(), []
    for page in range(1, max(1, min(pages, 3)) + 1):
        doc = get(f"/onchain/networks/{NET}/trending_pools",
                  {"duration": tf, "include": "base_token,quote_token,dex", "page": page}, ttl=60)
        if doc is None:
            break
        rows += _rows(doc, _TF[tf], seen)
    _remember_identity(rows)
    for i, r in enumerate(rows):
        r["rank"] = i + 1
    return {"ok": bool(rows), "cg_enabled": True, "tf": tf, "rows": rows, "as_of": int(_now()),
            "source": "coingecko", "endpoint": "onchain/networks/solana/trending_pools"}


def fresh(hours: int = 48) -> dict:
    """Pools created in the last `hours` that already carry real liquidity,
    across every Solana DEX, hottest first (megafilter). Falls back to the raw
    new_pools feed when megafilter is unavailable."""
    if not enabled():
        return _off()
    seen, rows, ep = set(), [], "onchain/pools/megafilter"
    for page in (1, 2):
        doc = _try("megafilter", "/onchain/pools/megafilter",
                   {"networks": NET, "pool_created_hour_max": int(hours), "reserve_in_usd_min": 3000,
                    "sort": "h6_trending", "include": "base_token,quote_token,dex", "page": page}, ttl=90)
        if doc is None:
            break
        rows += _rows(doc, "h24", seen)
    if not rows:
        ep = "onchain/networks/solana/new_pools"
        return dict(latest(), endpoint=ep)
    rows = [r for r in rows if r.get("age_min") is None or r["age_min"] <= hours * 60]
    _remember_identity(rows)
    return {"ok": bool(rows), "cg_enabled": True, "rows": rows, "as_of": int(_now()),
            "source": "coingecko", "endpoint": ep, "hours": hours}


def latest(pages: int = 3) -> dict:
    """The newest pools on every Solana DEX (new_pools), newest first. Feeds
    Discover New (non pump.fun venues) and the narrative resolver."""
    if not enabled():
        return _off()
    seen, rows = set(), []
    for page in range(1, max(1, min(pages, 5)) + 1):
        doc = get(f"/onchain/networks/{NET}/new_pools",
                  {"include": "base_token,quote_token,dex", "page": page}, ttl=60)
        if doc is None:
            break
        rows += _rows(doc, "m5", seen)
    rows.sort(key=lambda r: r.get("age_min") if r.get("age_min") is not None else 1e9)
    _remember_identity(rows)
    _index_new_pools(rows)
    return {"ok": bool(rows), "cg_enabled": True, "rows": rows, "as_of": int(_now()),
            "source": "coingecko", "endpoint": "onchain/networks/solana/new_pools"}


def movers(window: str = "1h") -> dict:
    """Biggest gainers with a liquidity and volume floor, so the board is moves
    that can actually be traded, not $2k pools printing 900%."""
    window = window if window in _TF else "1h"
    if not enabled():
        return _off({"window": window})
    key = _TF[window]
    doc = _try("megafilter", "/onchain/pools/megafilter",
               {"networks": NET, "sort": f"{key}_price_change_percentage_desc", "reserve_in_usd_min": 10000,
                "h24_volume_usd_min": 10000, "include": "base_token,quote_token,dex", "page": 1}, ttl=60)
    rows = _rows(doc, key) if doc else []
    ep = "onchain/pools/megafilter"
    if not rows:
        # Derived: the union of the trending boards, ranked by the move.
        ep = "onchain/networks/solana/trending_pools (derived)"
        seen, pool = set(), []
        for tf in ("1h", "6h", "24h"):
            pool += [r for r in trending(tf, pages=1).get("rows") or [] if r["token"] not in seen
                     and not seen.add(r["token"])]
        rows = [dict(r, chg_tf=r.get(f"change_{key}"), vol_tf=r.get(f"vol_{key}"), tf=key) for r in pool
                if (r.get("liquidity") or 0) >= 10000 and r.get(f"change_{key}") is not None]
    rows.sort(key=lambda r: -(r.get("chg_tf") or -1e9))
    _remember_identity(rows)
    return {"ok": bool(rows), "cg_enabled": True, "window": window, "rows": rows[:40],
            "as_of": int(_now()), "source": "coingecko", "endpoint": ep}


# ── one token ───────────────────────────────────────────────────────────────
_unsupported: dict = {}      # path kind -> until ts (a plan that refuses an endpoint)


def _try(kind: str, path: str, params=None, ttl=120.0, lane=None):
    """A non-core endpoint (megafilter, top_holders). A refusal parks it for
    six hours and never counts toward the auth switch-off."""
    if _unsupported.get(kind, 0) > _now():
        return None
    body = get(path, params, ttl=ttl, lane=lane, core=False)
    if body is None and _state.get("last_code") in (400, 401, 403, 404, 422):
        _unsupported[kind] = _now() + 6 * 3600
    return body


def token(mint: str, lane: str = None, top_holders: bool = True) -> dict:
    mint = (mint or "").strip()
    if not (32 <= len(mint) <= 44):
        return {"ok": False, "error": "bad mint", "cg_enabled": enabled()}
    if not enabled():
        return _off({"mint": mint})
    tdoc = get(f"/onchain/networks/{NET}/tokens/{mint}", {"include": "top_pools"}, ttl=60, lane=lane)
    idoc = get(f"/onchain/networks/{NET}/tokens/{mint}/info", None, ttl=600, lane=lane)
    if tdoc is None and idoc is None:
        return {"ok": False, "cg_enabled": True, "mint": mint, "error": "not indexed"}
    ta = ((tdoc or {}).get("data") or {}).get("attributes") or {}
    ia = ((idoc or {}).get("data") or {}).get("attributes") or {}
    pools = []
    inc = _included(tdoc)
    for it in (tdoc or {}).get("included") or []:
        if (it or {}).get("type") == "pool":
            r = pool_row(it, inc, "h24")
            if r:
                pools.append(r)
    pools.sort(key=lambda r: -(r.get("liquidity") or 0))
    top = pools[0] if pools else {}
    hold = ia.get("holders") or {}
    dist = hold.get("distribution_percentage") or {}
    top10 = _f(dist.get("top_10"))
    hcount = _i(hold.get("count"))
    vol24 = _f((ta.get("volume_usd") or {}).get("h24"))
    liq_total = _f(ta.get("total_reserve_in_usd"))
    created = min([r["created_at"] for r in pools if r.get("created_at")] or [0]) or None
    age_h = ((_now() - created) / 3600.0) if created else None
    traders = None
    if top:
        traders = (top.get("buyers") or 0) + (top.get("sellers") or 0)
    out = {
        "ok": True, "cg_enabled": True, "mint": mint, "source": "coingecko",
        "symbol": (ta.get("symbol") or ia.get("symbol") or "")[:20],
        "name": (ta.get("name") or ia.get("name") or "")[:60],
        "image": _img(ta.get("image_url") or ia.get("image_url")),
        "price": _f(ta.get("price_usd")),
        "fdv": _f(ta.get("fdv_usd")), "market_cap": _f(ta.get("market_cap_usd")),
        "liquidity": liq_total if liq_total is not None else top.get("liquidity"),
        "volume_h24": vol24,
        "change_h24": top.get("change_h24"),
        "age_h": round(age_h, 1) if age_h is not None else None, "created_at": created,
        "gt_score": _f(ia.get("gt_score")),
        "gt_score_details": ia.get("gt_score_details") or None,
        "holders": hcount, "holders_updated": hold.get("last_updated"),
        "top10_pct": top10,
        "holder_distribution": {k: _f(v) for k, v in dist.items()} if dist else None,
        "mint_authority": ia.get("mint_authority"), "freeze_authority": ia.get("freeze_authority"),
        "websites": ia.get("websites") or [], "twitter": ia.get("twitter_handle") or "",
        "telegram": ia.get("telegram_handle") or "",
        "pools": pools[:10], "pool_count": len(pools),
        "top_pool": top.get("pool") or "", "top_dex": top.get("launchpad") or "",
        "as_of": int(_now()),
    }
    out["tail"] = tail_grade(out["liquidity"], vol24, age_h, top10, traders)
    if top_holders:
        hdoc = _try("top_holders", f"/onchain/networks/{NET}/tokens/{mint}/top_holders",
                    {"holders": 10}, ttl=900, lane=lane)
        hl = (((hdoc or {}).get("data") or {}).get("attributes") or {}).get("holders") or []
        out["top_holders"] = [{"rank": _i(h.get("rank")), "address": h.get("address") or "",
                               "label": h.get("label"), "pct": _f(h.get("percentage")),
                               "value_usd": _f(h.get("value"))} for h in hl[:10] if isinstance(h, dict)]
    if out["symbol"]:
        _remember_identity([{"token": mint, "ticker": out["symbol"], "name": out["name"], "image": out["image"]}])
    return out


_OHLCV_TF = {"1m": ("minute", 1), "5m": ("minute", 5), "15m": ("minute", 15),
             "1h": ("hour", 1), "4h": ("hour", 4), "1d": ("day", 1)}


def ohlcv(pool: str, tf: str = "5m", limit: int = 300, lane: str = None, before: int = None) -> dict:
    pool = (pool or "").strip()
    if not (32 <= len(pool) <= 44):
        return {"ok": False, "error": "bad pool", "cg_enabled": enabled()}
    tf = tf if tf in _OHLCV_TF else "5m"
    if not enabled():
        return _off({"pool": pool, "tf": tf, "candles": []})
    frame, agg = _OHLCV_TF[tf]
    params = {"aggregate": agg, "limit": max(10, min(int(limit or 300), 1000)), "currency": "usd"}
    if before:
        params["before_timestamp"] = int(before)
    doc = get(f"/onchain/networks/{NET}/pools/{pool}/ohlcv/{frame}", params,
              ttl=30 if frame == "minute" else 300, lane=lane)
    lst = ((((doc or {}).get("data") or {}).get("attributes") or {}).get("ohlcv_list")) or []
    candles = []
    for c in lst:
        try:
            t, o, h, l, cl, v = c[:6]
            candles.append({"t": int(t), "o": float(o), "h": float(h), "l": float(l), "c": float(cl),
                            "v": float(v or 0)})
        except Exception:
            continue
    candles.sort(key=lambda c: c["t"])
    meta = (doc or {}).get("meta") or {}
    return {"ok": bool(candles), "cg_enabled": True, "pool": pool, "tf": tf, "candles": candles,
            "base": (meta.get("base") or {}).get("symbol"), "currency": "usd",
            "source": "coingecko", "as_of": int(_now())}


# ── non-blocking coin page enrichment ──────────────────────────────────────
_enrich: dict = {}           # mint -> (ts, compact dict)
_enrich_pending: set = set()
_ENRICH_TTL = float(os.getenv("MEMEHUNTR_CG_ENRICH_TTL", "300"))
_pool_sem = threading.Semaphore(3)


def _enrich_run(mint: str) -> None:
    try:
        with _pool_sem:
            t = token(mint, lane="ui", top_holders=False)   # a person opened this coin
        if t.get("ok"):
            _enrich[mint] = (_now(), {
                "gt_score": t.get("gt_score"), "gt_score_details": t.get("gt_score_details"),
                "holders": t.get("holders"), "top10_pct": t.get("top10_pct"),
                "holder_distribution": t.get("holder_distribution"),
                "fdv": t.get("fdv"), "market_cap": t.get("market_cap"),
                "liquidity": t.get("liquidity"), "pool_count": t.get("pool_count"),
                "top_pool": t.get("top_pool"), "top_dex": t.get("top_dex"),
                "volume_h24": t.get("volume_h24"), "tail": t.get("tail"),
                "symbol": t.get("symbol"), "name": t.get("name"), "image": t.get("image"),
                "as_of": t.get("as_of")})
        else:
            _enrich[mint] = (_now(), None)
        if len(_enrich) > 4000:
            for k in sorted(_enrich, key=lambda k: _enrich[k][0])[:800]:
                _enrich.pop(k, None)
    except Exception as e:
        log.debug(f"cg enrich {mint[:6]}: {type(e).__name__}")
    finally:
        with _lock:
            _enrich_pending.discard(mint)


def coin_enrichment(mint: str):
    """The CoinGecko facts for a coin page, from memory only. A miss (or a
    stale copy) starts one background fetch and the next poll has it. Never
    blocks the request. None when off or not known yet."""
    if not mint or not enabled():
        return None
    hit = _enrich.get(mint)
    now = _now()
    if not hit or now - hit[0] > _ENRICH_TTL:
        with _lock:
            go = mint not in _enrich_pending
            if go:
                _enrich_pending.add(mint)
        if go:
            threading.Thread(target=_enrich_run, args=(mint,), daemon=True, name="cg-enrich").start()
    return hit[1] if hit else None


def _placeholder(sym: str, mint: str) -> bool:
    s = (sym or "").strip().lstrip("$")
    if not s or s == "?":
        return True
    if "…" in s and len(s) <= 12:
        return True
    return bool(mint) and (s == mint[:6] or s == mint[:4] or s.lower() == mint[:6].lower())


def attach_coin(r):
    """Fold CoinGecko into an /api/coin payload: cg block always (when known),
    identity/holders/top-10 only where ours is missing or stale."""
    if not isinstance(r, dict) or r.get("error"):
        return r
    if (r.get("chain") or "solana") != "solana":
        return r
    mint = r.get("mint") or ""
    e = coin_enrichment(mint)
    if not e:
        return r
    r = dict(r)
    r["cg"] = {k: e.get(k) for k in ("gt_score", "gt_score_details", "holders", "top10_pct", "fdv",
                                     "market_cap", "liquidity", "pool_count", "top_pool", "top_dex",
                                     "volume_h24", "tail", "as_of")}
    if _placeholder(r.get("symbol"), mint) and e.get("symbol"):
        r["symbol"] = e["symbol"]
        r["symbol_source"] = "coingecko"
    if not r.get("name") and e.get("name"):
        r["name"] = e["name"]
    if not r.get("image") and e.get("image"):
        r["image"] = e["image"]
    if e.get("holders") and (r.get("holders") in (None, 0) or r.get("holders_unavailable") or r.get("holders_stale")):
        r["holders"] = e["holders"]
        r["holders_source"] = "coingecko"
        r.pop("holders_unavailable", None)
        r.pop("holders_stale", None)
    if r.get("top10_pct") is None and e.get("top10_pct") is not None:
        r["top10_pct"] = e["top10_pct"]
        r["top10_source"] = "coingecko"
    if not r.get("fdv") and e.get("fdv"):
        r["fdv"] = e["fdv"]
    return r


# ── identity (name / symbol / image) for coins nobody named ────────────────
_id_q: dict = {}             # mint -> Event
_id_res: dict = {}           # mint -> (ts, dict|None)
_id_lock = threading.Lock()
_id_thread = {"t": None}
ID_NEG_TTL = 6 * 3600


def _id_worker() -> None:
    while True:
        time.sleep(2.0)
        with _id_lock:
            batch = list(_id_q.keys())[:30]
        if not batch:
            continue
        doc = None
        if enabled():
            doc = get(f"/onchain/networks/{NET}/tokens/multi/" + ",".join(sorted(batch)), None,
                      ttl=1800, lane="bg")
        found = {}
        for t in (doc or {}).get("data") or []:
            a = (t or {}).get("attributes") or {}
            addr = a.get("address") or ""
            if addr:
                found[addr] = {"ticker": (a.get("symbol") or "")[:14], "name": (a.get("name") or "")[:60],
                               "image": _img(a.get("image_url"))}
        _stats["identity_batches"] += 1
        now = _now()
        with _id_lock:
            for m in batch:
                hit = found.get(m)
                if hit:
                    _stats["identity_hits"] += 1
                _id_res[m] = (now, hit)
                ev = _id_q.pop(m, None)
                if ev:
                    ev.set()
            if len(_id_res) > 20000:
                for k in sorted(_id_res, key=lambda k: _id_res[k][0])[:4000]:
                    _id_res.pop(k, None)


def identity(mint: str, wait_s: float = 3.0):
    """{ticker,name,image} from CoinGecko for a Solana mint, batched 30 per
    call (tokens/multi). Waits up to wait_s. None when off or unknown."""
    if not mint or not enabled():
        return None
    hit = _id_res.get(mint)
    if hit and (hit[1] or _now() - hit[0] < ID_NEG_TTL):
        return hit[1]
    with _id_lock:
        ev = _id_q.get(mint)
        if ev is None:
            if len(_id_q) > 300:
                return None
            ev = threading.Event()
            _id_q[mint] = ev
        if _id_thread["t"] is None or not _id_thread["t"].is_alive():
            th = threading.Thread(target=_id_worker, daemon=True, name="cg-identity")
            _id_thread["t"] = th
            th.start()
    if wait_s > 0:
        ev.wait(wait_s)
    hit = _id_res.get(mint)
    return hit[1] if hit else None


# ── new pools index (read by the narrative detector, another process) ──────
def _index_new_pools(rows) -> None:
    try:
        try:
            with open(NEW_POOLS_FILE) as fh:
                cur = json.load(fh)
            if not isinstance(cur, dict):
                cur = {}
        except Exception:
            cur = {}
        now = int(_now())
        for r in rows or []:
            if r.get("ticker"):
                cur[r["token"]] = {"s": r["ticker"], "n": r.get("name") or "",
                                   "at": int(r.get("created_at") or now), "dex": r.get("dex") or ""}
        cutoff = now - 48 * 3600
        cur = {k: v for k, v in cur.items() if int(v.get("at") or 0) >= cutoff}
        if len(cur) > 6000:
            cur = dict(sorted(cur.items(), key=lambda kv: -int(kv[1].get("at") or 0))[:6000])
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = NEW_POOLS_FILE + f".tmp{os.getpid()}"
        with open(tmp, "w") as fh:
            json.dump({"updated": now, "source": "coingecko new_pools", **{"pools": cur}}, fh)
        os.replace(tmp, NEW_POOLS_FILE)
    except Exception as e:
        log.debug(f"cg new pools index: {type(e).__name__}")


_bg = {"t": None}
NEW_POOLS_EVERY_S = float(os.getenv("MEMEHUNTR_CG_NEWPOOLS_EVERY_S", "180"))


def _bg_loop() -> None:
    while True:
        try:
            if enabled():
                latest(pages=2)
        except Exception as e:
            log.debug(f"cg bg: {type(e).__name__}")
        time.sleep(NEW_POOLS_EVERY_S)


def start_background() -> None:
    if os.getenv("MEMEHUNTR_CG_BG", "1") in ("0", "false", "off"):
        return
    with _lock:
        if _bg["t"] is None or not _bg["t"].is_alive():
            th = threading.Thread(target=_bg_loop, daemon=True, name="cg-newpools")
            _bg["t"] = th
            th.start()


# ── health / config ─────────────────────────────────────────────────────────
def health() -> dict:
    on, why = status()
    with _lock:
        _load_state()
        _roll_day()
        return {"cg_enabled": on, "reason": why,
                "expires": datetime.fromtimestamp(EXPIRES_AT, timezone.utc).isoformat(),
                "key_installed": bool(_key_state.get("key")),
                "auth_strikes": int(_state.get("strikes") or 0),
                "today": {"calls": int(_state["day_calls"]), "bg": int(_state["day_bg"]),
                          "cap": DAILY_CAP, "bg_cap": int(DAILY_CAP * BG_SHARE)},
                "per_min": {"used": len(_win_all), "cap": PER_MIN, "bg_used": len(_win_bg), "bg_cap": BG_PER_MIN},
                "last_ok": int(_state.get("last_ok") or 0), "last_err": _state.get("last_err") or "",
                "cached_urls": len(_cache), **{k: v for k, v in _stats.items()}}


def app_config_fields() -> dict:
    on, why = status()
    if on:
        start_background()
    return {"cg_enabled": on, "coingecko": {"enabled": on, "reason": why,
                                            "attribution": "Data: CoinGecko API"}}


# ── routes: /api/radar/* ────────────────────────────────────────────────────
def _q1(q, k, d=""):
    v = (q or {}).get(k)
    if isinstance(v, list):
        return (v[0] if v else d) or d
    return v or d


def api(path: str, q: dict) -> dict:
    """GET /api/radar/<what>. Public, cached, read only."""
    rest = path[len("/api/radar/"):].strip("/")
    what, _, arg = rest.partition("/")
    if enabled():
        start_background()
    if what == "trending":
        return trending(_q1(q, "tf", "1h"))
    if what == "new":
        return latest() if _q1(q, "latest") in ("1", "true") else fresh()
    if what == "movers":
        return movers(_q1(q, "window", "1h"))
    if what == "token":
        return token(arg or _q1(q, "mint"))
    if what == "ohlcv":
        return ohlcv(arg or _q1(q, "pool"), _q1(q, "tf", "5m"), int(_f(_q1(q, "limit", "300")) or 300))
    if what == "health":
        return health()
    return {"ok": False, "error": "unknown radar route",
            "routes": ["trending?tf=5m|1h|6h|24h", "new", "new?latest=1", "movers?window=5m|1h|6h|24h",
                       "token/<mint>", "ohlcv/<pool>?tf=1m|5m|15m|1h|4h|1d", "health"]}
