"""The currency codes a spot FX or metals pair may be made of (owner decision 2026-11-03).

Delivery correction 2026-11-03, item 4: `GBPUSB` ran every forex read because a six-letter word
was taken for a pair. The owner chose the ISO 4217 standard as the identity of a pair's two halves,
for every row, tracked or not ("Full ISO 4217 list, all rows"). `services/instruments.py:identity_refusal`
reads this set. It is the standard, not a product allowlist: a real pair such as `USDTHB` stays an
instrument whether or not a provider serves it, and a provider's own read refuses what it cannot serve.

Source: ISO 4217 List One, the active alphabetic currency codes, transcribed here by hand. It was not
checked against the maintenance agency's file in this change, because a session may not download
it. Edit this set when the agency publishes a change. Rules applied:
- the fund and test units are left out (`BOV`, `CHE`, `CHW`, `CLF`, `COU`, `MXV`, `USN`, `UYI`,
  `UYW`, `XBA`–`XBD`, `XDR`, `XSU`, `XTS`, `XUA`, `XXX`): no spot pair is quoted in them;
- the precious metals `XAU`, `XAG`, `XPT` and `XPD` are kept: they are ISO 4217 codes and the
  terminal's spot metals (`XAUUSD`);
- `ANG` (replaced by `XCG` in 2025) and `BGN` (Bulgaria joined the euro in 2026) are kept, so a stored
  pair in either is not refused during the change-over;
- `CNH`, the offshore yuan, is a market code outside ISO 4217. The quote stream already serves it
  (`dataservices/symbol_map.py`), so it is kept.
"""

from __future__ import annotations

#: ISO 4217 active currency codes, A to Z (see the module docstring for what is left out and why).
ISO_4217_CURRENCIES: frozenset[str] = frozenset({
    "AED", "AFN", "ALL", "AMD", "ANG", "AOA", "ARS", "AUD", "AWG", "AZN",
    "BAM", "BBD", "BDT", "BGN", "BHD", "BIF", "BMD", "BND", "BOB", "BRL", "BSD", "BTN", "BWP",
    "BYN", "BZD",
    "CAD", "CDF", "CHF", "CLP", "CNY", "COP", "CRC", "CUP", "CVE", "CZK",
    "DJF", "DKK", "DOP", "DZD",
    "EGP", "ERN", "ETB", "EUR",
    "FJD", "FKP",
    "GBP", "GEL", "GHS", "GIP", "GMD", "GNF", "GTQ", "GYD",
    "HKD", "HNL", "HTG", "HUF",
    "IDR", "ILS", "INR", "IQD", "IRR", "ISK",
    "JMD", "JOD", "JPY",
    "KES", "KGS", "KHR", "KMF", "KPW", "KRW", "KWD", "KYD", "KZT",
    "LAK", "LBP", "LKR", "LRD", "LSL", "LYD",
    "MAD", "MDL", "MGA", "MKD", "MMK", "MNT", "MOP", "MRU", "MUR", "MVR", "MWK", "MXN", "MYR",
    "MZN",
    "NAD", "NGN", "NIO", "NOK", "NPR", "NZD",
    "OMR",
    "PAB", "PEN", "PGK", "PHP", "PKR", "PLN", "PYG",
    "QAR",
    "RON", "RSD", "RUB", "RWF",
    "SAR", "SBD", "SCR", "SDG", "SEK", "SGD", "SHP", "SLE", "SOS", "SRD", "SSP", "STN", "SVC",
    "SYP", "SZL",
    "THB", "TJS", "TMT", "TND", "TOP", "TRY", "TTD", "TWD", "TZS",
    "UAH", "UGX", "USD", "UYU", "UZS",
    "VED", "VES", "VND", "VUV",
    "WST",
    "XAF", "XCD", "XCG", "XOF", "XPF",
    "YER",
    "ZAR", "ZMW", "ZWG",
})

#: Precious metals with ISO 4217 codes: gold, silver, platinum, palladium.
ISO_4217_METALS: frozenset[str] = frozenset({"XAU", "XAG", "XPT", "XPD"})

#: Market codes outside ISO 4217 that the terminal already serves as a pair half.
MARKET_CURRENCY_CODES: frozenset[str] = frozenset({"CNH"})

_PAIR_HALVES = ISO_4217_CURRENCIES | ISO_4217_METALS | MARKET_CURRENCY_CODES


def is_pair_half(code: str | None) -> bool:
    """Whether `code` may be one half of a spot FX or metals pair (`GBP`, `XAU`, `CNH`). Pure."""
    return str(code or "").strip().upper() in _PAIR_HALVES
