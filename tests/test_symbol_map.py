"""Symbol forms (ROADMAP B-next) — pure, no network."""

from __future__ import annotations

from dataservices.symbol_map import canonical_crypto, compact_crypto


def test_compact_crypto_joins_base_and_quote():
    assert compact_crypto("BTC-USD") == "BTCUSD"
    assert compact_crypto("eth-usdt") == "ETHUSDT"   # case-insensitive input, USDT quote


def test_compact_crypto_refuses_a_symbol_without_the_dash_form():
    assert compact_crypto("BTCUSD") is None
    assert compact_crypto("BTC-") is None
    assert compact_crypto("") is None


def test_canonical_crypto_rebrands_legacy_ticker():
    # MATIC was rebranded POL (Sep 2024); the retired pair 404s everywhere.
    assert canonical_crypto("MATIC-USD") == "POL-USD"
    assert canonical_crypto("matic-usd") == "POL-USD"   # case-insensitive
    assert canonical_crypto("MATIC-USDT") == "POL-USDT"  # quote preserved


def test_canonical_crypto_passes_through_unaliased():
    assert canonical_crypto("BTC-USD") == "BTC-USD"
    assert canonical_crypto("ETH-USD") == "ETH-USD"
    # unparseable / non-crypto forms are returned untouched
    assert canonical_crypto("EURUSD") == "EURUSD"
    assert canonical_crypto("") == ""
