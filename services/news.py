"""News Feed — merged headlines tagged to tracked instruments.

World wire when a news-provider key is set; otherwise per-instrument company
news on symbols in the registry. Services never import OpenBB directly.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

from concurrency import parallel_map
from config import get_settings
from dataservices.symbol_map import compact_crypto
from marketdata import provider_state
from services import degrade
from services import instruments as reg

MACRO_KEYWORDS: list[str] = [
    "fed", "fomc", "powell", "interest rate", "rate cut", "rate hike", "inflation",
    "cpi", "pce", "treasury", "yield", "payroll", "nonfarm", "jobs report",
    "unemployment", "gdp", "recession", "tariff", "dollar", "central bank",
]

# Curated name aliases for index/commodity futures. The bare 2-char symbol ("es", "ym",
# "nq"…) is meaningless in prose and only ever tagged headlines by accident (matching the
# "es" inside "prices"/"businesses"), so we tag these on the names people actually write.
# Extends the long-standing GC→gold/bullion mapping to the rest of the futures board.
_FUT_ALIASES: dict[str, set[str]] = {
    "GC": {"gold", "bullion"},
    "SI": {"silver"},
    "HG": {"copper"},
    "CL": {"crude", "wti", "oil"},
    "NG": {"natural gas", "natgas"},
    "ES": {"s&p 500", "s&p500", "spx", "e-mini"},
    "NQ": {"nasdaq", "nasdaq 100"},
    "YM": {"dow", "dow jones"},
    "RTY": {"russell", "russell 2000"},
}

# FX currency → news keywords (currency name + its central bank). Used to mine the world wire
# for a spot pair, which has no company-news ticker (B9). Keying on the *distinctive*
# (non-USD) leg keeps matches on-topic — a "Swiss franc"/"SNB" story for USDCHF — instead of
# every "dollar" headline. Metals (XAU/XAG) route as forex here, so they get gold/silver.
_FX_CCY: dict[str, list[str]] = {
    "USD": ["u.s. dollar", "greenback", "federal reserve"],
    "EUR": ["euro", "ecb", "eurozone"],
    "GBP": ["pound", "sterling", "bank of england"],
    "JPY": ["yen", "bank of japan"],
    "CHF": ["swiss franc", "snb"],
    "AUD": ["australian dollar", "aussie", "rba"],
    "CAD": ["canadian dollar", "loonie"],
    "NZD": ["new zealand dollar", "kiwi", "rbnz"],
    "CNH": ["yuan", "renminbi", "pboc"],
    "CNY": ["yuan", "renminbi", "pboc"],
    "XAU": ["gold", "bullion"],
    "XAG": ["silver"],
}


def _fx_keywords(inst: reg.TrackedInstrument) -> list[str]:
    """News keywords for a spot FX/metals pair: the distinctive (non-USD) legs' currency
    terms, so a world-wire match is pair-relevant (USDCHF → 'swiss franc'/'snb', not every
    'dollar' mention). Falls back to both legs when neither is USD (e.g. EURGBP), and to the
    label when the symbol isn't a clean 6-char pair. Pure/testable."""
    sym = (inst.symbol or "").upper().replace("/", "").replace("=X", "")
    if len(sym) < 6:
        return [w for w in {(inst.label or "").lower(), sym.lower()} if len(w) >= 3]
    legs = [sym[:3], sym[3:6]]
    non_usd = [c for c in legs if c != "USD"]
    use = non_usd or legs
    kws: list[str] = []
    for c in use:
        kws.extend(_FX_CCY.get(c, []))
    return kws


def _compile_kws(keywords: Sequence[str]) -> re.Pattern | None:
    """Compile a tag's keywords into one WHOLE-WORD regex. A keyword then matches only as a
    standalone token — so the futures code "es" hits the ticker "ES" or "e-mini" but never
    the "es" buried inside "prices"/"businesses" (the bug that tagged half the world wire
    to ES). Blob is lower-cased upstream, so matching is case-insensitive by construction."""
    parts = sorted({re.escape(k) for k in keywords if k}, key=len, reverse=True)
    if not parts:
        return None
    return re.compile(r"(?<!\w)(?:" + "|".join(parts) + r")(?!\w)")


_MACRO_PAT = _compile_kws(MACRO_KEYWORDS)


def fx_leg_pattern(ccy: str) -> re.Pattern | None:
    """Whole-word pattern for ONE currency's news terms (`_FX_CCY`), or None for an unknown
    currency — so a caller can tell which leg of a cross a headline is about."""
    return _compile_kws(_FX_CCY.get((ccy or "").upper(), []))

#: The world wire's providers as (name, the setting holding its key). EMPTY since the owner retired the
#: last one (brief 76 R6; its key setting removed 2026-10-28): `benzinga` / `tiingo` / `intrinio` were
#: reachable only through OpenBB. With no world wire the keyword fallback reports no provider rather than
#: asking a provider nothing can reach; the next news source is added here with its own client.
_WORLD_PROVIDERS: tuple[tuple[str, str], ...] = ()


def _world_wire(*, provider: str, limit: int) -> list[dict]:
    """The world news wire — the one place it enters. No source since brief 76 R6: the only wire
    was retired and its client deleted. Raising keeps every caller's control flow
    exactly as under the declared-lapsed state — a failed wire is an ERROR, never a quiet day."""
    raise provider_state.ProviderRetired(f"world news wire ({provider})")


def _company_wire(ticker: str, *, provider: str, limit: int) -> list[dict]:
    """Symbol-tagged company news — the one place it enters; no source since brief 76 R6 (see above)."""
    raise provider_state.ProviderRetired(f"company news ({provider})")


def _world_provider() -> str | None:
    settings = get_settings()
    for provider, attr in _WORLD_PROVIDERS:
        if getattr(settings, attr, None):
            return provider
    return None


def _macro_tagged(blob: str) -> bool:
    return bool(_MACRO_PAT and _MACRO_PAT.search(blob))


def _excerpt(item: dict) -> str | None:
    return item.get("excerpt") or item.get("text") or item.get("body")


def _news_ticker(inst: reg.TrackedInstrument) -> str | None:
    # A future takes the forex path: keywords only and no company-news ticker (owner decision 2026-11-13,
    # MAR-35). MAR-190 group 2 removed the selector `futures_news_source`. Its box value was `keywords`.
    if inst.asset == "futures":
        return None
    if inst.meta.get("news_symbol"):
        return inst.meta["news_symbol"]
    if inst.asset in ("equity", "etf"):
        return inst.symbol
    if inst.asset == "crypto":
        return compact_crypto(inst.symbol) or inst.symbol.replace("-", "")
    return None


def _keyword_map(owner: str | None) -> dict[str, list[str]]:
    """Build headline→instrument tags from ONE tenant's registry (`None` = the system union).

    🔴 SCOPED TO THE CALLER (brief 19 leftovers, 2026-09-30). The world wire is one shared feed,
    but its TAGS were built from every tenant's rows — keywords from their private labels, tags
    that are their instrument ids — so `GET /news` told any account which instruments other
    accounts track that were in the news. A caller's headlines now carry only its own tags."""
    out: dict[str, list[str]] = {}
    for inst in reg.list_all(owner=owner):
        out[inst.code or inst.id] = _instrument_keywords(inst)
    return out


def _instrument_keywords(inst: reg.TrackedInstrument) -> list[str]:
    """The headline keywords for ONE instrument, built from that instrument alone, so a caller's
    own read never takes another tenant's label (the union keeps the earliest-added row)."""
    key = inst.code or inst.id
    words = {inst.label.lower(), inst.symbol.lower(), key.lower()}
    if inst.meta.get("name"):
        words.add(str(inst.meta["name"]).lower())
    if inst.asset == "futures":
        words.add(inst.symbol.lower().replace("=f", ""))
        words.update(_FUT_ALIASES.get(key, set()))
    if inst.asset == "crypto" and "-" in inst.symbol:
        words.add(inst.symbol.split("-")[0].lower())
    return [w for w in words if len(w) >= 2]


def _compiled_keyword_map(owner: str | None) -> dict[str, re.Pattern]:
    """Registry keyword map compiled to whole-word patterns (built once per feed call)."""
    return {code: pat for code, kws in _keyword_map(owner).items()
            if (pat := _compile_kws(kws)) is not None}


def _proxy_headline(item: dict, tag: str) -> dict:
    tags = [tag]
    blob = f"{item.get('title') or ''} {_excerpt(item) or ''}".lower()
    if _macro_tagged(blob):
        tags.append("macro")
    return {
        "date": str(item.get("date")) if item.get("date") else None,
        "title": item.get("title"),
        "source": item.get("source"),
        "url": item.get("url"),
        "excerpt": _excerpt(item),
        "tags": tags,
    }


def _world_headline(item: dict, kw_patterns: dict[str, re.Pattern]) -> dict:
    excerpt = _excerpt(item)
    blob = f"{item.get('title') or ''} {excerpt or ''}".lower()
    tags: list[str] = []
    if _macro_tagged(blob):
        tags.append("macro")
    for code, pat in kw_patterns.items():
        if pat.search(blob):
            tags.append(code)
    return {
        "date": str(item.get("date")) if item.get("date") else None,
        "title": item.get("title"),
        "source": item.get("source") or item.get("site"),
        "url": item.get("url"),
        "excerpt": excerpt,
        "tags": tags,
    }


def _dedupe_sorted(headlines: Sequence[dict], limit: int) -> list[dict]:
    seen: set[str] = set()
    out: list[dict] = []
    for h in headlines:
        key = (h["url"] or h["title"] or "").strip().lower()
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(h)
    out.sort(key=lambda h: h["date"] or "", reverse=True)
    return out[:limit]


def _world_feed(limit: int, provider: str, *, owner: str | None) -> dict:
    raw = _world_wire(provider=provider, limit=max(limit * 2, 50))
    kw_patterns = _compiled_keyword_map(owner)
    headlines = _dedupe_sorted([_world_headline(i, kw_patterns) for i in raw], limit)
    return {
        "count": len(headlines),
        "provider": provider,
        "filter": "world",
        "sources": {"world": provider},
        "errors": None,
        "headlines": headlines,
    }


def _proxy_feed(limit: int, targets: dict[str, reg.TrackedInstrument], provider: str) -> dict:
    if not targets:
        return {
            "count": 0,
            "provider": provider,
            "filter": "registry",
            "sources": {},
            "errors": None,
            "headlines": [],
        }
    per_instrument = max(limit, 20)
    seen: set[str] = set()
    headlines: list[dict] = []
    errors: dict[str, str] = {}
    # Per tag, where its news came from: "ticker" (company news), "keywords" (world wire by
    # keyword), "no_provider" (keywords exist but no world-wire key is configured) or "none" — no
    # source exists for it. Neither of the last two is a quiet day.
    coverage: dict[str, str] = {}

    def _fetch(item):
        tag, inst = item
        ticker = _news_ticker(inst)
        if not ticker:
            # Forex/futures have no company-news ticker. This is NOT an error — returning
            # an empty, error-free result lets the world-wire keyword fallback (below) run and,
            # if it also finds nothing, leaves the section 'skipped' rather than 'degraded'
            # (the B9 fix: an empty FX news call used to trip the circuit breaker → the
            # `news` factor showed degraded and never voted on FX verdicts).
            return tag, [], None
        try:
            return tag, _company_wire(ticker, provider=provider, limit=per_instrument), None
        except Exception as exc:  # noqa: BLE001
            # A short operator-facing note, never the exception class/message — this `errors`
            # entry rides the /news envelope that MCP and Alice read directly, and a provider
            # exception can carry the request URL (i.e. the key). Detail goes to the log.
            return tag, [], degrade.reason(exc, label=f"news:{tag}")

    def _world_by_keywords(tag: str, kws: list[str]) -> tuple[list[dict], str | None]:
        """Mine the world wire for headlines matching any of `kws` → (items, error). Shared by
        the crypto, FX and futures fallbacks.

        🔴 A FAILED world fetch is an ERROR, not "no news" (audit 2026-09-29, owner decision). It
        used to return [] — so a dead wire read as a quiet symbol, `measured` stayed True and the
        news factor voted on nothing. The error now lands in `errors[tag]` like a ticker failure.
        """
        wp = _world_provider()
        pat = _compile_kws(kws) if wp else None
        if pat is None:
            return [], None
        try:
            world = _world_wire(provider=wp, limit=max(per_instrument * 3, 60))
        except Exception as exc:  # noqa: BLE001
            return [], degrade.reason(exc, label=f"news:{tag}")
        return [item for item in world
                if pat.search(f"{item.get('title') or ''} {_excerpt(item) or ''}".lower())], None

    def _fallback_keywords(tag: str, inst: reg.TrackedInstrument) -> list[str]:
        """The world-wire keywords for an instrument with no company-news rows: crypto by its
        registry keywords, FX/metals by the pair's currency terms (B9), futures by the curated
        names people write (`_FUT_ALIASES` — never the bare 2-char root, which matches prose)."""
        if inst.asset == "crypto":
            return _instrument_keywords(inst)
        if inst.asset in ("forex", "fx"):
            return _fx_keywords(inst)
        if inst.asset == "futures":
            return sorted(_FUT_ALIASES.get((inst.code or "").upper(), set()))
        return []

    for tag, raw, err in parallel_map(_fetch, targets.items()):
        inst = targets[tag]
        if err:
            errors[tag] = err
            coverage[tag] = "ticker"
            continue
        coverage[tag] = "ticker" if _news_ticker(inst) else "none"
        if not raw:
            kws = _fallback_keywords(tag, inst)
            if kws and not _world_provider():
                # Keywords with no world-wire provider configured are no source either.
                coverage[tag] = "no_provider"
            elif kws:
                coverage[tag] = "keywords"
                raw, werr = _world_by_keywords(tag, kws)
                if werr:
                    errors[tag] = werr
                    continue
        for item in raw:
            h = _proxy_headline(item, tag)
            dedupe_key = (h["url"] or h["title"] or "").strip().lower()
            if not dedupe_key:
                continue
            if dedupe_key in seen:
                for existing in headlines:
                    if (existing["url"] or existing["title"] or "").strip().lower() == dedupe_key:
                        if tag not in existing["tags"]:
                            existing["tags"].append(tag)
                        break
                continue
            seen.add(dedupe_key)
            headlines.append(h)

    if not headlines and errors and len(errors) == len(targets):
        raise RuntimeError(f"all news fetches failed (e.g. {next(iter(errors.values()))})")

    headlines.sort(key=lambda h: h["date"] or "", reverse=True)
    return {
        "count": len(headlines[:limit]),
        "provider": provider,
        "filter": "registry",
        "sources": {tag: _news_ticker(inst) for tag, inst in targets.items()},
        "coverage": coverage,
        "errors": errors or None,
        "headlines": headlines[:limit],
    }


def feed(*, owner: str | None, limit: int = 50, instrument: str | reg.TrackedInstrument | None = None,
         provider: str = "none") -> dict:
    """Merged, tagged, deduped news feed (newest first).

    🔴 `owner` IS REQUIRED and scopes the RESOLVE (owner decision 2026-09-29, tenant
    isolation): `reg.resolve` defaults to the UNION of every tenant's registry, which made this
    read a membership oracle and returned another tenant's private label. `owner=<principal>`
    for a user-facing read; `owner=None` only for a deliberate system read, or when `instrument`
    is an already-resolved instance.
    """
    if instrument:
        inst = (instrument if isinstance(instrument, reg.TrackedInstrument)
                else reg.resolve(instrument, owner=owner))
        tag = inst.code or inst.id
        return _proxy_feed(limit, {tag: inst}, provider)

    world_provider = _world_provider()
    world_error = None
    if world_provider:
        try:
            return _world_feed(limit, world_provider, owner=owner)
        except Exception as exc:  # noqa: BLE001 — named below, never swallowed
            world_error = degrade.reason(exc, label="news:world")
    # The fallback mines the CALLER'S OWN instruments (owner decision 2026-09-29): it used to
    # list every tenant's. A failed world wire is named, not read as a quiet day.
    out = _proxy_feed(limit, reg.news_wire_targets(owner=owner), provider)
    if world_error:
        out["errors"] = {**(out.get("errors") or {}), "world": world_error}
    return out
