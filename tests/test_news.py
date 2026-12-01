"""News feed — world-wire vs proxy fallback + tagging (no network).

The composition is exercised over the feed's two wire entry points, `services/news._world_wire` and
`_company_wire` — stubbed here. Both have no source since the only wire was retired, and raise
`provider_retired`; this logic is kept for the next source.
"""

from __future__ import annotations

import pytest

#: The registry is per-tenant; these tests exercise one tenant.
OWNER = "__local__"


@pytest.fixture
def clear_settings(monkeypatch):
    for k in ("BENZINGA_API_KEY", "TIINGO_API_KEY", "INTRINIO_API_KEY"):
        monkeypatch.delenv(k, raising=False)
    import config

    config.get_settings.cache_clear()
    yield monkeypatch
    config.get_settings.cache_clear()


def _a_world_wire(mp):
    """Register a stand-in world wire keyed by a setting that still exists. The last real one was
    retired and its key setting removed, so `_WORLD_PROVIDERS` is empty in the product; the
    composition below is kept for the next source and exercised through this stand-in."""
    import config
    from services import news as svc

    mp.setattr(svc, "_WORLD_PROVIDERS", (("next-wire", "fred_api_key"),))
    mp.setenv("FRED_API_KEY", "f")
    config.get_settings.cache_clear()


def test_world_provider_priority(clear_settings):
    import config
    from services import news as svc

    assert svc._world_provider() is None  # no keys → proxy feed
    # Since the old data library was removed a Tiingo / Benzinga / Intrinio key no longer selects a world
    # wire: those providers were reachable only through that library, and we own no client for them. The
    # loss is a decision, not hidden here.
    for key in ("TIINGO_API_KEY", "BENZINGA_API_KEY", "INTRINIO_API_KEY"):
        clear_settings.setenv(key, "k")
    config.get_settings.cache_clear()
    assert svc._world_provider() is None
    _a_world_wire(clear_settings)
    assert svc._world_provider() == "next-wire"


def test_world_headline_tags_macro_and_instrument(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "terminal.db"))
    import config

    config.get_settings.cache_clear()
    from services import instruments as reg
    from services import news as svc

    reg.add("futures", "GC=F", owner=OWNER)
    h = svc._world_headline({
        "title": "Gold rallies as the Fed signals a rate cut",
        "text": "bullion up on dovish FOMC", "url": "u1", "date": "2026-06-09", "site": "wire",
    }, svc._compiled_keyword_map(None))
    assert "macro" in h["tags"] and "GC" in h["tags"]
    assert h["source"] == "wire"
    config.get_settings.cache_clear()


def test_compile_kws_matches_whole_words_only():
    """Regression: the 2-char futures fragment 'es' (from ES=F) must match only the
    standalone ticker/name, never the 'es' buried inside ordinary words — the bug that
    tagged half the world wire to ES."""
    from services import news as svc

    pat = svc._compile_kws(["es", "s&p 500", "e-mini"])
    for benign in ("prices climb despite weak businesses",
                   "dow scores fresh record", "the rally isn't over"):
        assert not pat.search(benign), benign
    for hit in ("es futures rise", "the s&p 500 rallied", "e-mini leads"):
        assert pat.search(hit), hit


def test_world_headline_no_es_substring_false_positive(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    import config

    config.get_settings.cache_clear()
    from services import instruments as reg
    from services import news as svc

    reg.add("futures", "ES=F", owner=OWNER)  # S&P 500 E-mini → contributes the fragment "es"
    patterns = svc._compiled_keyword_map(None)
    unrelated = svc._world_headline(
        {"title": "Dow scores fresh record despite tepid jobs report",
         "text": "small businesses raise prices", "url": "u1", "date": "2026-07-02"}, patterns)
    assert "ES" not in unrelated["tags"]
    real = svc._world_headline(
        {"title": "S&P 500 futures climb", "text": "e-mini leads the move",
         "url": "u2", "date": "2026-07-02"}, patterns)
    assert "ES" in real["tags"]
    config.get_settings.cache_clear()


def test_feed_uses_world_wire_when_key_set(clear_settings, monkeypatch):
    from services import news as svc

    _a_world_wire(clear_settings)

    def fake_world(provider="wire", limit=100):
        assert provider == "next-wire"
        return [
            {"title": "Dollar climbs", "text": "DXY up", "url": "a", "date": "2026-06-09"},
            {"title": "Dollar climbs", "text": "dup", "url": "a", "date": "2026-06-09"},  # dupe
            {"title": "Nasdaq slips", "text": "tech stocks down", "url": "b", "date": "2026-06-08"},
        ]

    monkeypatch.setattr(svc, "_world_wire", fake_world)
    out = svc.feed(owner=None, limit=10)
    assert out["filter"] == "world" and out["provider"] == "next-wire"
    assert out["count"] == 2  # deduped by url
    assert out["headlines"][0]["title"] == "Dollar climbs"  # newest first


def test_feed_falls_back_to_proxy_without_key(clear_settings, monkeypatch, tmp_path):
    import config
    from services import instruments as reg
    from services import news as svc

    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    config.get_settings.cache_clear()
    reg.add("equity", "AAPL", owner=OWNER)

    def fake_company(symbol, provider="wire", limit=50):
        return [{"title": f"{symbol} news", "url": f"u-{symbol}", "date": "2026-06-09"}]

    monkeypatch.setattr(svc, "_company_wire", fake_company)
    out = svc.feed(owner=None, limit=10)
    assert out["filter"] == "registry"
    assert out["count"] >= 1


def test_crypto_news_ticker_is_the_compact_pair(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    import config

    config.get_settings.cache_clear()
    from services import instruments as reg
    from services import news as svc

    inst = reg.add("crypto", "BTC-USD", owner=OWNER)
    assert svc._news_ticker(inst) == "BTCUSD"
    config.get_settings.cache_clear()


def test_crypto_feed_falls_back_to_world_keywords(clear_settings, monkeypatch, tmp_path):
    import config
    from services import instruments as reg
    from services import news as svc

    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    _a_world_wire(clear_settings)
    inst = reg.add("crypto", "BTC-USD", owner=OWNER)

    def fake_company(symbol, provider="wire", limit=50):
        assert symbol == "BTCUSD"
        return []

    def fake_world(provider="wire", limit=100):
        return [
            {"title": "Bitcoin rallies on ETF inflows", "text": "btc up", "url": "u-btc", "date": "2026-06-11"},
            {"title": "Oil slips", "text": "crude down", "url": "u-oil", "date": "2026-06-10"},
        ]

    monkeypatch.setattr(svc, "_company_wire", fake_company)
    monkeypatch.setattr(svc, "_world_wire", fake_world)
    out = svc.feed(owner=None, limit=10, instrument=inst.id)
    assert out["count"] == 1
    assert "Bitcoin" in out["headlines"][0]["title"]
    config.get_settings.cache_clear()


def test_fx_keywords_key_on_non_usd_leg():
    """USDCHF keys on the distinctive Swiss-franc terms, not 'dollar' (precision)."""
    import types

    from services import news as svc
    chf = types.SimpleNamespace(symbol="USDCHF", label="US Dollar / Swiss Franc", asset="forex")
    kws = svc._fx_keywords(chf)
    assert "swiss franc" in kws and "snb" in kws
    assert "u.s. dollar" not in kws  # USD leg dropped when a non-USD leg exists
    # Cross with no USD leg → both legs' keywords.
    eurgbp = types.SimpleNamespace(symbol="EURGBP", label="Euro / British Pound", asset="forex")
    kg = svc._fx_keywords(eurgbp)
    assert "euro" in kg and "pound" in kg
    # Metals route as forex → gold.
    xau = types.SimpleNamespace(symbol="XAUUSD", label="Gold", asset="forex")
    assert "gold" in svc._fx_keywords(xau)


def test_fx_feed_falls_back_to_world_keywords(clear_settings, monkeypatch, tmp_path):
    """B9: a spot FX pair (no news ticker) now mines the world wire by currency keyword
    instead of erroring — the `news` factor gets real coverage and no degraded flag."""
    import config
    from services import instruments as reg
    from services import news as svc

    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    _a_world_wire(clear_settings)
    inst = reg.add("forex", "USDCHF", owner=OWNER)

    def fake_company(symbol, provider="wire", limit=50):  # must never be called for FX
        raise AssertionError("FX has no company-news ticker; company_news must not be called")

    def fake_world(provider="wire", limit=100):
        return [
            {"title": "Swiss franc jumps as SNB holds", "text": "chf up", "url": "u-chf", "date": "2026-07-11"},
            {"title": "Oil slips on demand fears", "text": "crude down", "url": "u-oil", "date": "2026-07-10"},
        ]

    monkeypatch.setattr(svc, "_company_wire", fake_company)
    monkeypatch.setattr(svc, "_world_wire", fake_world)
    out = svc.feed(owner=None, limit=10, instrument=inst.id)
    assert out["errors"] is None                       # no 'no news symbol' error → not degraded
    assert out["count"] == 1                            # only the CHF-relevant headline matched
    assert "Swiss franc" in out["headlines"][0]["title"]
    config.get_settings.cache_clear()


def test_fx_feed_no_error_without_world_provider(clear_settings, monkeypatch, tmp_path):
    """No world-provider key → FX feed is empty but STILL error-free (skipped, not degraded)."""
    import config
    from services import instruments as reg
    from services import news as svc

    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    config.get_settings.cache_clear()  # no news key set
    inst = reg.add("forex", "EURUSD", owner=OWNER)
    out = svc.feed(owner=None, limit=10, instrument=inst.id)
    assert out["errors"] is None and out["count"] == 0
    config.get_settings.cache_clear()


def test_feed_falls_back_when_world_wire_errors(clear_settings, monkeypatch, tmp_path):
    from services import instruments as reg
    from services import news as svc

    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    _a_world_wire(clear_settings)
    reg.add("equity", "AAPL", owner=OWNER)

    def boom(provider="wire", limit=100):
        raise RuntimeError("402 paywalled")

    def fake_company(symbol, provider="wire", limit=50):
        return [{"title": f"{symbol} news", "url": f"u-{symbol}", "date": "2026-06-09"}]

    monkeypatch.setattr(svc, "_world_wire", boom)
    monkeypatch.setattr(svc, "_company_wire", fake_company)
    out = svc.feed(owner=None, limit=10)
    assert out["filter"] == "registry"  # gracefully degraded to proxy


# ── Routing correctness ────────────────────────────────────────────

def _keyed(clear_settings, monkeypatch, tmp_path):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    _a_world_wire(clear_settings)


def test_a_failed_world_wire_is_an_error_not_a_quiet_pair(clear_settings, monkeypatch, tmp_path):
    """RED before: `_world_by_keywords` returned [] on an exception, so a dead wire read as "no
    news" and the pair's news factor voted on nothing. Now the single target's failure raises."""
    from services import instruments as reg
    from services import news as svc

    _keyed(clear_settings, monkeypatch, tmp_path)
    inst = reg.add("forex", "USDJPY", owner=OWNER)

    def boom(provider="wire", limit=100):
        raise RuntimeError("wire down")

    monkeypatch.setattr(svc, "_world_wire", boom)
    with pytest.raises(RuntimeError, match="all news fetches failed"):
        svc.feed(owner=None, limit=10, instrument=inst.id)


def test_futures_without_a_proxy_mine_the_wire_by_their_curated_names(clear_settings, monkeypatch, tmp_path):
    """RED before: only crypto/FX had a keyword fallback, so CL=F (no ETF proxy) had no news."""
    from services import instruments as reg
    from services import news as svc

    _keyed(clear_settings, monkeypatch, tmp_path)
    inst = reg.add("futures", "CL=F", owner=OWNER)
    monkeypatch.setattr(svc, "_world_wire", lambda provider="wire", limit=100: [
        {"title": "Crude jumps on supply cut", "url": "u1", "date": "2026-09-29 10:00:00"},
        {"title": "Chipmaker beats estimates", "url": "u2", "date": "2026-09-29 10:00:00"}])
    out = svc.feed(owner=None, limit=10, instrument=inst.id)
    assert [h["title"] for h in out["headlines"]] == ["Crude jumps on supply cut"]
    assert set(out["coverage"].values()) == {"keywords"}


def test_a_symbol_with_no_source_says_none(clear_settings, monkeypatch, tmp_path):
    from services import instruments as reg
    from services import news as svc

    _keyed(clear_settings, monkeypatch, tmp_path)
    inst = reg.add("futures", "ZB=F", owner=OWNER)   # no proxy, no curated names
    out = svc.feed(owner=None, limit=10, instrument=inst.id)
    assert set(out["coverage"].values()) == {"none"} and out["headlines"] == []


def test_keywords_without_a_world_provider_are_no_source(clear_settings, monkeypatch, tmp_path):
    import config
    from services import instruments as reg
    from services import news as svc

    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    config.get_settings.cache_clear()
    inst = reg.add("forex", "EURUSD", owner=OWNER)
    assert set(svc.feed(owner=None, limit=10, instrument=inst.id)["coverage"].values()) == {"no_provider"}



def test_one_failed_target_is_an_error_while_others_still_answer(clear_settings, monkeypatch, tmp_path):
    from services import instruments as reg
    from services import news as svc

    _keyed(clear_settings, monkeypatch, tmp_path)
    fx = reg.add("forex", "USDJPY", owner=OWNER)
    eq = reg.add("equity", "AAPL", owner=OWNER)

    def boom(provider="wire", limit=100):
        raise RuntimeError("wire down")

    monkeypatch.setattr(svc, "_world_wire", boom)
    monkeypatch.setattr(svc, "_company_wire", lambda symbol, provider="wire", limit=50: [
        {"title": "AAPL news", "url": "u-a", "date": "2026-09-29 10:00:00"}])
    out = svc._proxy_feed(10, {fx.code or fx.id: fx, eq.code or eq.id: eq}, "wire")
    assert [h["title"] for h in out["headlines"]] == ["AAPL news"]
    assert list((out["errors"] or {}).keys()) == [fx.code or fx.id]
