"""Offline tests for cmc.py (CMC 2026-12-08). No network, no key needed.
Run: cd server && python -m pytest -q test_cmc.py"""
import importlib
import os
import tempfile


def _fresh(tmp, key=None):
    os.environ["MEMEHUNTR_CMC_DATA_DIR"] = tmp
    kf = os.path.join(tmp, "cmc.key")
    os.environ["MEMEHUNTR_CMC_KEY_FILE"] = kf
    if key is not None:
        with open(kf, "w") as fh:
            fh.write(key)
    import cmc
    return importlib.reload(cmc)


def test_off_without_key():
    with tempfile.TemporaryDirectory() as t:
        m = _fresh(t)
        assert m.status() == (False, "no_key")
        assert m.api("/api/cmc/pulse", {})["cmc_enabled"] is False
        assert m.app_config_fields()["cmc_enabled"] is False
        r = {"mint": "abc", "price": 1.0}
        assert m.attach_coin(r) is r          # untouched while off


def test_kill_switch():
    with tempfile.TemporaryDirectory() as t:
        m = _fresh(t, key="x")
        os.environ["MEMEHUNTR_CMC"] = "0"
        try:
            assert m.status() == (False, "off")
        finally:
            os.environ.pop("MEMEHUNTR_CMC")
        assert m.status() == (True, "ok")


def test_health_never_leaks_key():
    with tempfile.TemporaryDirectory() as t:
        m = _fresh(t, key="SECRET-KEY-123")
        assert "SECRET-KEY-123" not in repr(m.health())
        assert "SECRET-KEY-123" not in repr(m.app_config_fields())


def test_index_from_map():
    with tempfile.TemporaryDirectory() as t:
        m = _fresh(t)
        doc = {"data": [
            {"id": 5426, "slug": "solana", "symbol": "SOL", "name": "Solana", "rank": 5, "platform": None},
            {"id": 23095, "slug": "bonk1", "symbol": "BONK", "name": "Bonk", "rank": 60,
             "platform": {"slug": "solana", "token_address": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"}},
            {"id": 99999, "slug": "bonk-bridged", "symbol": "BONK", "name": "Bonk (bridged)", "rank": 4000,
             "platform": {"slug": "solana", "token_address": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"}},
            {"id": 1027, "slug": "ethereum", "symbol": "ETH", "name": "Ethereum", "rank": 2, "platform": None},
        ]}
        idx = m._index_from_map([doc])
        assert idx[m.SOL_MINT]["id"] == 5426
        assert idx["DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"]["id"] == 23095   # best ranked wins
        assert len(idx) == 2


def test_cross_check_gaps_and_symbol():
    with tempfile.TemporaryDirectory() as t:
        m = _fresh(t, key="x")
        mint = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"
        m._idx.update(ts=m._now(), loaded=True, by_mint={mint: {"id": 23095, "symbol": "BONK", "name": "Bonk", "slug": "bonk1", "rank": 60}})
        m._q_res[23095] = (m._now(), {"rank": 60, "price": 2.0e-6, "mc": 160e6, "vol_24h": 1e8, "chg_24h": 3.0,
                                      "chg_1h": 0.1, "fdv": 170e6})
        r = m.attach_coin({"mint": mint, "symbol": "DOG", "price": 1.9e-6, "mc": 167e6})
        c = r["cmc"]
        assert c["listed"] and c["rank"] == 60
        assert c["price_gap_pct"] == -5.0
        assert c["symbol_match"] is False        # we call it DOG, CMC says BONK: flagged
        r2 = m.attach_coin({"mint": "NotListed111", "symbol": "X"})
        assert r2["cmc"] == {"listed": False}


def test_sentiment_line():
    with tempfile.TemporaryDirectory() as t:
        m = _fresh(t)
        s = m.sentiment_line({"value": 20}, {"total_mc_chg_24h": -2.345})
        assert "extreme fear (20/100)" in s and "down 2.3%" in s
        assert m.sentiment_line({"value": None}, {}) == ""
