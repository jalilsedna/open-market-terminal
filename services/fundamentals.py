"""Fundamentals view: the terminal's bottom-up brain.

Composes a per-ticker fundamentals dashboard from SentiSense: company profile, valuation,
quality, growth, peers and the analyst consensus. Each block fetches on its own, so a failed
or refused read degrades to an `errors` entry and never breaks the view. This module also
serves the valuation models (`valuation_inputs`, `peer_symbols`) through the same reads,
cache, stop rule and freshness limits.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any


def _pick(d: dict, *keys: str) -> Any:
    """First present, non-None value among `keys`."""
    for k in keys:
        if isinstance(d, dict) and d.get(k) is not None:
            return d[k]
    return None


def _ratio(numer: Any, denom: Any) -> float | None:
    try:
        return (float(numer) - float(denom)) / float(denom) if denom else None
    except (TypeError, ValueError, ZeroDivisionError):
        return None


def _next_earnings(rows: Any) -> dict:
    """Next upcoming earnings date + days away, and the latest reported surprise."""
    rows = rows if isinstance(rows, list) else []
    today = datetime.now(UTC).date()
    upcoming = []
    for r in rows:
        d = _pick(r, "date", "epsDate")
        try:
            dd = date.fromisoformat(str(d)[:10])
        except (TypeError, ValueError):
            continue
        upcoming.append((dd, r))
    upcoming.sort(key=lambda x: x[0])
    nxt = next((x for x in upcoming if x[0] >= today), None)
    last = next((x for x in reversed(upcoming) if x[0] < today), None)
    return {
        "next_date": nxt[0].isoformat() if nxt else None,
        "days_away": (nxt[0] - today).days if nxt else None,
        "last_eps_actual": _pick(last[1], "epsActual", "eps") if last else None,
        "last_eps_estimate": _pick(last[1], "epsEstimated", "epsEstimate") if last else None,
    }


def _read(valuation: dict, quality: dict, growth: dict, dcf: dict, analyst: dict, earnings: dict) -> dict:
    """Interpreted one-line fundamental verdict — signal context, not advice."""
    parts: list[str] = []
    flags: list[str] = []

    # Valuation: PRIMARY axis is relative (current P/E vs its own 5y median) — a
    # naive DCF over-flags premium compounders as "expensive", so DCF is kept as
    # informational context, not the label. Fall back to DCF only if no P/E history.
    pe, pe_med = valuation.get("pe"), valuation.get("pe_median")
    gap = dcf.get("gap")
    valuation_label = None
    rel = (pe / pe_med) if (isinstance(pe, (int, float)) and isinstance(pe_med, (int, float)) and pe_med > 0 and pe > 0) else None
    if rel is not None:
        valuation_label = "cheap" if rel < 0.85 else "expensive" if rel > 1.15 else "fair"
        detail = f"P/E {pe:.0f} vs 5y-med {pe_med:.0f}"
        if isinstance(gap, (int, float)):
            detail += f", DCF {gap:+.0%}"
        parts.append(f"{valuation_label} ({detail})")
    elif isinstance(gap, (int, float)):
        valuation_label = "cheap" if gap > 0.15 else "expensive" if gap < -0.15 else "fair"
        parts.append(f"{valuation_label} (DCF {gap:+.0%})")

    pio, z = quality.get("piotroski"), quality.get("altman_z")
    quality_label = None
    if pio is not None:
        quality_label = "strong" if pio >= 7 else "weak" if pio <= 3 else "mixed"
        detail = f"Piotroski {int(pio)}" + (f", Z {z:.1f}" if isinstance(z, (int, float)) else "")
        parts.append(f"{quality_label} quality ({detail})")
        if isinstance(z, (int, float)) and z < 1.8:
            flags.append(f"Altman-Z {z:.1f} — distress zone")

    rg = growth.get("revenue")
    growth_label = None
    if rg is not None:
        growth_label = "growing" if rg > 0.02 else "declining" if rg < -0.02 else "flat"
        parts.append(f"{growth_label} (rev {rg:+.0%})")

    up = analyst.get("upside")
    if up is not None:
        parts.append(f"analysts {up:+.0%}")

    days = earnings.get("days_away")
    if days is not None:
        parts.append(f"earnings in {days}d")
        if 0 <= days <= 14:
            flags.append(f"earnings in {days}d — event risk")

    return {
        "verdict": " · ".join(parts) or "insufficient fundamental data",
        "labels": {"valuation": valuation_label, "quality": quality_label, "growth": growth_label},
        "flags": flags,
    }


def dashboard(symbol: str) -> dict:
    """Per-ticker fundamentals dashboard. SentiSense is the only source (MAR-190, owner decision 2026-11-15)."""
    return _sentisense_dashboard(symbol.upper().strip())


# --- SentiSense (owner decision D4, 2026-11-09; every field shape measured on the box that day, AAPL) --- #
# Nine reads: profile, quote, TTM valuation, quarterly statements, consensus, earnings calendar, estimates,
# peers and analyst rating actions (display only). The vendor serves the profile, P/E, P/S and market cap itself; P/B, ROE, the margins, current
# ratio and debt/equity are COMPUTED here from its statements and say so. Not served, so None: beta,
# revenue segments, Piotroski, Altman Z, a DCF and a 5-year P/E history. With no P/E history and no quality
# score the valuation and quality labels stay None; only growth and the analyst upside can reach the brain.
# Freshness: a consensus older than `_SS_MAX_CONSENSUS_AGE_D` days or a latest quarter that ended more
# than `_SS_MAX_QUARTER_AGE_D` days ago gives no upside or growth (safety rule 4).

_SS_CACHE: dict[str, tuple[float, dict]] = {}
_SS_LOCK = __import__("threading").Lock()
_SS_TTL_S = 3600.0
_SS_FAIL_TTL_S = 120.0
_SS_MAX_CONSENSUS_AGE_D = 7
_SS_MAX_QUARTER_AGE_D = 200
_SS_MIN_ANALYSTS = 3
_SS_ACTIONS_WINDOW_D = 90
_SS_ACTIONS_MAX = 12
# After a 401, 403 or 429 the vendor said stop: no SentiSense read from this board for one minute (its
# `Retry-After` on a 429 is 60 s), so a screen across many equities cannot keep calling a stopped key.
_SS_STOP_S = 60.0
_SS_STOPPED_UNTIL = 0.0


class _BadPayload(Exception):
    """A 200 answer without the block's expected key."""


def _num(v: Any) -> float | None:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def _div(a: Any, b: Any, *, positive_denominator: bool = False) -> float | None:
    a, b = _num(a), _num(b)
    if a is None or b is None or b == 0.0 or (positive_denominator and b < 0):
        return None
    return a / b


def _ss_quarters(payload: dict) -> list[dict]:
    """Three-month periods, newest first."""
    rows = [r for r in payload.get("periods") or [] if isinstance(r, dict)
            and r.get("periodMonths") == 3 and r.get("periodEndDate")]
    return sorted(rows, key=lambda r: str(r["periodEndDate"]), reverse=True)


def _ends(quarters: list[dict]) -> list[date] | None:
    try:
        return [date.fromisoformat(str(q["periodEndDate"])[:10]) for q in quarters]
    except ValueError:
        return None


def _consecutive(quarters: list[dict], n: int) -> bool:
    """The newest n quarters follow each other (each end 80 to 100 days after the next older one)."""
    ends = _ends(quarters[:n]) if len(quarters) >= n else None
    return bool(ends) and all(80 <= (ends[i] - ends[i + 1]).days <= 100 for i in range(n - 1))


def _ttm(quarters: list[dict], field: str) -> float | None:
    if not _consecutive(quarters, 4):
        return None
    vals = [_num(q.get(field)) for q in quarters[:4]]
    return sum(vals) if all(v is not None for v in vals) else None


def _yoy(quarters: list[dict], field: str) -> float | None:
    """The newest quarter against the same quarter a year before: five consecutive quarters, about 365 days apart."""
    if not _consecutive(quarters, 5):
        return None
    ends = _ends([quarters[0], quarters[4]])
    if not ends or not 350 <= (ends[0] - ends[1]).days <= 380:
        return None
    new, old = _num(quarters[0].get(field)), _num(quarters[4].get(field))
    return (new - old) / old if new is not None and old is not None and old > 0 else None


def _age_days(iso: Any, today: date) -> int | None:
    try:
        return (today - date.fromisoformat(str(iso)[:10])).days
    except (TypeError, ValueError):
        return None


def _ss_read(errors: dict[str, str], name: str, fn, expect: str | None):
    """One guarded SentiSense read. A failure lands in `errors[name]` and gives None. After a 401, 403
    or 429 no read starts for `_SS_STOP_S` seconds. A preview answer and a missing `expect` key are errors."""
    global _SS_STOPPED_UNTIL
    import time as _time

    from dataservices import sentisense as ss
    from services import degrade

    if _time.monotonic() < _SS_STOPPED_UNTIL:
        errors[name] = "SentiSense stopped the key (401, 403 or 429); no read for one minute"
        return None
    try:
        payload = fn()["payload"]
        if isinstance(payload, dict) and payload.get("isPreview") is True:
            raise _BadPayload("preview (partial) answer")
        if expect == "list":
            if not isinstance(payload, list):
                raise _BadPayload("unexpected answer shape")
        elif expect and (not isinstance(payload, dict) or payload.get(expect) is None):
            raise _BadPayload("unexpected answer shape")
        return payload
    except ss.SentisenseStopped as exc:
        _SS_STOPPED_UNTIL = _time.monotonic() + _SS_STOP_S
        errors[name] = degrade.reason(exc)
        return None
    except Exception as exc:  # noqa: BLE001 - each block degrades on its own
        errors[name] = degrade.reason(exc)
        return None


def _sentisense_dashboard(symbol: str) -> dict:
    import copy
    import time as _time

    from dataservices import sentisense as ss

    with _SS_LOCK:
        hit = _SS_CACHE.get(symbol)
    if hit and _time.monotonic() < hit[0]:
        return copy.deepcopy(hit[1])

    today = datetime.now(UTC).date()
    errors: dict[str, str] = {}

    def read(name: str, fn, expect: str | None):
        return _ss_read(errors, name, fn, expect)

    def data(payload: Any) -> Any:
        return payload.get("data") if isinstance(payload, dict) else None

    prof = read("profile", lambda: ss.profile(symbol), "ticker") or {}
    quo = read("quote", lambda: ss.quote(symbol), "currentPrice") or {}
    cur = read("valuation", lambda: ss.fundamentals_current(symbol), "available") or {}
    stm = read("statements", lambda: ss.fundamentals_history(symbol), "periods") or {}
    con = data(read("consensus", lambda: ss.consensus(symbol), "data")) or {}
    cal = data(read("earnings", lambda: ss.calendar_for(
        symbol, (today - timedelta(days=120)).isoformat(), (today + timedelta(days=180)).isoformat()), "data")) or {}
    est = data(read("estimates", lambda: ss.estimates(symbol), "data")) or {}
    peers_raw = read("peers", lambda: ss.similar(symbol), "list") or []
    actions_raw = data(read("actions", lambda: ss.analyst_actions(symbol), "data")) or []

    q = _ss_quarters(stm) if stm else []
    if stm and not q:
        errors["statements"] = "no quarterly statement in the answer"
    last = q[0] if q else {}
    quarter_age = _age_days(last.get("periodEndDate"), today)
    quarter_fresh = quarter_age is not None and quarter_age <= _SS_MAX_QUARTER_AGE_D
    if q and not quarter_fresh:
        errors["statements"] = f"latest quarter ended {quarter_age} days ago — too old for growth"
    equity = _num(last.get("totalEquity"))
    ni_ttm = _ttm(q, "netIncome")
    market_cap = _num(quo.get("marketCap"))
    market_cap_basis = "SentiSense quote"
    if market_cap is None and _num(prof.get("marketCap")) is not None:
        market_cap, market_cap_basis = _num(prof.get("marketCap")), "SentiSense profile (quote had none)"
    revenue = _num(last.get("revenue"))

    profile = {"name": prof.get("name"), "sector": prof.get("sector"), "industry": prof.get("industry"),
               "exchange": prof.get("primaryExchange"), "price": _num(quo.get("currentPrice")),
               "market_cap": market_cap, "beta": None, "currency": prof.get("currency"), "ceo": prof.get("ceo"),
               "employees": prof.get("employees"), "country": prof.get("country"),
               "website": prof.get("homepageUrl"), "description": prof.get("description"),
               "market_cap_basis": market_cap_basis, "week52_high": _num(quo.get("week52High")), "week52_low": _num(quo.get("week52Low")),
               "price_basis": "SentiSense quote, 15-minute delayed", "price_timestamp": quo.get("timestamp")}
    available = cur.get("available") is True
    valuation = {"pe": _num(cur.get("peTTM")) if available else None, "pe_median": None,
                 "ps": _num(cur.get("psTTM")) if available else None,
                 "pb": _div(market_cap, equity, positive_denominator=True),
                 "ev_ebitda": None, "dividend_yield": _num(quo.get("dividendYield")), "fcf_yield": None,
                 "earnings_yield": _div(cur.get("epsTTM"), cur.get("currentPrice")) if available else None,
                 "quarters_included": cur.get("quartersIncluded"),
                 "basis": "P/E and P/S from SentiSense TTM; P/B computed: market cap ÷ latest equity",
                 "provider": "sentisense"}
    quality = {"piotroski": None, "altman_z": None,
               "roe": _div(ni_ttm, equity, positive_denominator=True), "roic": None,
               "gross_margin": _div(last.get("grossProfit"), revenue, positive_denominator=True),
               "operating_margin": _div(last.get("operatingIncome"), revenue, positive_denominator=True),
               "net_margin": _div(last.get("netIncome"), revenue, positive_denominator=True),
               "current_ratio": _div(last.get("currentAssets"), last.get("currentLiabilities"), positive_denominator=True),
               "debt_to_equity": _div(last.get("debt"), equity, positive_denominator=True),
               "basis": "computed from the latest quarterly statement"}
    growth = {"revenue": _yoy(q, "revenue") if quarter_fresh else None,
              "eps": _yoy(q, "epsDiluted") if quarter_fresh else None,
              "net_income": _yoy(q, "netIncome") if quarter_fresh else None,
              "fiscal_year": last.get("fiscalYear"), "basis": "quarter vs the same quarter a year before"}

    cons_age = _age_days(con.get("updatedAt"), today)
    analysts = con.get("numberOfAnalysts")
    target, cons_price = _num(con.get("targetMean")), _num(con.get("currentPrice"))
    usable = (target is not None and cons_price and cons_age is not None and cons_age <= _SS_MAX_CONSENSUS_AGE_D
              and isinstance(analysts, int) and analysts >= _SS_MIN_ANALYSTS)
    if con and not usable:
        errors["consensus"] = (f"consensus not usable (age {cons_age} days, {analysts} analysts; needs ≤ "
                               f"{_SS_MAX_CONSENSUS_AGE_D} days and ≥ {_SS_MIN_ANALYSTS} analysts)")
    analyst = {"target": target if usable else None, "target_basis": "consensus" if usable else None,
               "upside": _ratio(target, cons_price) if usable else None, "rating": con.get("consensusLabel"),
               "rating_source": "analyst_consensus" if con.get("consensusLabel") else None,
               "analysts": analysts, "as_of": con.get("updatedAt"),
               "target_low": _num(con.get("targetLow")), "target_high": _num(con.get("targetHigh")),
               "counts": {k: con.get(k) for k in ("strongBuy", "buy", "hold", "sell", "strongSell")}}
    # Rating actions of the last `_SS_ACTIONS_WINDOW_D` days, newest first: display only, no vote.
    actions: list[dict] | None = None if "actions" in errors else []
    for r in actions_raw if isinstance(actions_raw, list) else []:
        age = _age_days(r.get("actionDate"), today) if isinstance(r, dict) else None
        if age is not None and 0 <= age <= _SS_ACTIONS_WINDOW_D:
            actions.append({"date": str(r["actionDate"])[:10], "firm": r.get("firm"), "from": r.get("fromGrade"),
                            "to": r.get("toGrade"), "action": r.get("actionType"), "age_days": age})
    if actions is not None:
        actions = sorted(actions, key=lambda x: x["date"], reverse=True)[:_SS_ACTIONS_MAX]
    analyst["actions"] = actions

    cal_rows = [r for r in cal.get("earnings") or [] if isinstance(r, dict)]
    earnings = _next_earnings([{"date": r.get("earningsDate"), "epsActual": r.get("actualEps"),
                                "epsEstimated": r.get("estimatedEps")} for r in cal_rows])
    nxt = next((r for r in cal_rows if str(r.get("earningsDate"))[:10] == earnings.get("next_date")), {})
    earnings.update({"confirmed": nxt.get("confirmed"), "time": nxt.get("earningsTime")})
    if earnings.get("confirmed") is not True:
        earnings["days_away_unconfirmed"] = earnings.pop("days_away")
        earnings["days_away"] = None
    estimates = {"forward": est.get("estimates"), "surprises": est.get("surprises")}
    peers = [{"symbol": r.get("symbol"), "name": r.get("name")} for r in peers_raw if isinstance(r, dict)][:10] or None
    dcf = {"fair_value": None, "gap": None}
    period = ({"period": last.get("fiscalPeriod"), "fiscal_year": last.get("fiscalYear"),
               "date": str(last.get("periodEndDate"))[:10], "filed": last.get("filingDate"),
               "age_days": quarter_age, "basis": "quarterly", "provider": "sentisense"} if last else None)
    out = {"symbol": symbol, "enabled": True, "provider": "sentisense", "profile": profile,
           "valuation": valuation, "quality": quality, "growth": growth, "dcf": dcf, "analyst": analyst,
           "earnings": earnings, "estimates": estimates, "period": period, "peers": peers, "segments": None,
           "read": _read(valuation, quality, growth, dcf, analyst, earnings), "errors": errors,
           "disclaimer": "Fundamental signal context — not investment advice or a standalone trigger."}
    ttl = _SS_TTL_S if not errors else _SS_FAIL_TTL_S
    with _SS_LOCK:
        _SS_CACHE[symbol] = (_time.monotonic() + ttl, copy.deepcopy(out))
    return out


# --- Inputs of the valuation models (`services/reverse_dcf.py`) --- #
# Four of the nine reads above: quote, TTM valuation, statements and profile (for the trading currency). The reads use the
# same `_ss_read` stop rule, the same cache and the same freshness limit as the dashboard. Only reads that
# the dashboard already makes are made here. A statement figure of a quarter older than
# `_SS_MAX_QUARTER_AGE_D` days is None, so no model gets a number from stale statements.

def _currency(v: Any) -> str | None:
    """A currency code in upper case, or None. The profile answers `usd`, the statements answer `USD` (measured 2026-11-23)."""
    code = str(v).strip().upper() if v else ""
    return code or None


def valuation_inputs(symbol: str) -> dict:
    """The SentiSense inputs a valuation model needs for one symbol, each with its basis and as-of date.

    Keys: price, market_cap (with bases), equity, debt, cash, net_debt (debt minus cash, None when either
    is missing), net_income_ttm, revenue_ttm and free_cash_flow_ttm (each the sum of four consecutive
    quarters, named in `ttm_periods`), eps_ttm and pe_ttm (the vendor's TTM valuation), `latest_quarter` (the
    as-of date of the statements), `quarter_fresh`, `currency` (the trading currency of the profile),
    `reported_currency` (the currency of the latest statements) and `errors`. An ADR trades in one currency
    and reports in another: TSM trades in USD and reports in TWD (measured on the box, 2026-11-23).
    The quarterly `freeCashFlow` is a three-month figure, equal to operating cash flow plus the negative
    capex, and equal to the Twelve Data quarterly value (AAPL, measured on the box, 2026-11-23). `debt`
    is total debt (AAPL: 80.1B against 68.2B long-term debt). `cash` is cash and equivalents. The answer
    has no short-term investments field, so net debt does not subtract them.
    A value that was not read, or whose quarter is too old, is None. Missing is never zero."""
    import copy
    import time as _time

    from dataservices import sentisense as ss

    sym = (symbol or "").upper().strip()
    key = f"inputs:{sym}"
    with _SS_LOCK:
        hit = _SS_CACHE.get(key)
    if hit and _time.monotonic() < hit[0]:
        return copy.deepcopy(hit[1])

    today = datetime.now(UTC).date()
    errors: dict[str, str] = {}

    def read(name: str, fn, expect: str | None):
        return _ss_read(errors, name, fn, expect)

    quo = read("quote", lambda: ss.quote(sym), "currentPrice") or {}
    cur = read("valuation", lambda: ss.fundamentals_current(sym), "available") or {}
    stm = read("statements", lambda: ss.fundamentals_history(sym), "periods") or {}
    prof = read("profile", lambda: ss.profile(sym), "ticker") or {}

    q = _ss_quarters(stm) if stm else []
    if stm and not q:
        errors["statements"] = "no quarterly statement in the answer"
    last = q[0] if q else {}
    quarter_age = _age_days(last.get("periodEndDate"), today)
    fresh = quarter_age is not None and quarter_age <= _SS_MAX_QUARTER_AGE_D
    if q and not fresh:
        errors["statements"] = f"latest quarter ended {quarter_age} days ago — too old for a valuation"
    market_cap = _num(quo.get("marketCap"))
    market_cap_basis = "SentiSense quote"
    if market_cap is None and _num(prof.get("marketCap")) is not None:
        market_cap, market_cap_basis = _num(prof.get("marketCap")), "SentiSense profile (quote had none)"
    available = cur.get("available") is True and fresh
    ttm_ok = fresh and _consecutive(q, 4)
    debt = _num(last.get("debt")) if fresh else None
    cash = _num(last.get("cash")) if fresh else None
    out = {"symbol": sym, "provider": "sentisense",
           "price": _num(quo.get("currentPrice")), "price_basis": "SentiSense quote, 15-minute delayed",
           "price_timestamp": quo.get("timestamp"),
           "market_cap": market_cap, "market_cap_basis": market_cap_basis,
           "currency": _currency(prof.get("currency")),
           "reported_currency": _currency(last.get("reportedCurrency")),
           "equity": _num(last.get("totalEquity")) if fresh else None,
           "debt": debt, "cash": cash,
           "net_debt": debt - cash if debt is not None and cash is not None else None,
           "net_income_ttm": _ttm(q, "netIncome") if fresh else None,
           "revenue_ttm": _ttm(q, "revenue") if fresh else None,
           "free_cash_flow_ttm": _ttm(q, "freeCashFlow") if fresh else None,
           "ttm_periods": [str(r["periodEndDate"])[:10] for r in q[:4]] if ttm_ok else None,
           "eps_ttm": _num(cur.get("epsTTM")) if available else None,
           "pe_ttm": _num(cur.get("peTTM")) if available else None,
           "latest_quarter": str(last["periodEndDate"])[:10] if last else None,
           "quarter_age_days": quarter_age, "quarter_fresh": fresh, "errors": errors}
    with _SS_LOCK:
        _SS_CACHE[key] = (_time.monotonic() + (_SS_TTL_S if not errors else _SS_FAIL_TTL_S), copy.deepcopy(out))
    return out


def peer_symbols(symbol: str) -> dict:
    """The SentiSense peer list of a symbol: `{"symbols": [...], "errors": {...}}`, at most 10 names."""
    from dataservices import sentisense as ss

    sym = (symbol or "").upper().strip()
    errors: dict[str, str] = {}
    raw = _ss_read(errors, "peers", lambda: ss.similar(sym), "list") or []
    seen: list[str] = []
    for r in raw:
        s = str(r.get("symbol") or "").upper().strip() if isinstance(r, dict) else ""
        if s and s != sym and s not in seen:
            seen.append(s)
    return {"symbols": seen[:10], "errors": errors}
