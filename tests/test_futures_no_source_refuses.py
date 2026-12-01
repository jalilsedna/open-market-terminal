"""The market-data client of a retired vendor is gone.

That client served futures substitutes, FX/crypto/equity intraday charts and quotes. It is
deleted with the vendor. These pin that it stays gone and that the reads only it served refuse with the
typed `provider_retired` — never an empty list that reads as "no bars yet". Twelve Data's FX and
equity/ETF daily reads are pinned in their own tests (`test_fx_history_validation.py`,
`test_price_history_direct.py`).
Network-free.
"""
from __future__ import annotations

import pytest

from dataservices import market
from marketdata import provider_state

# the stored Databento series is the only daily path of NQ, ES, GC, 6E and 6B. These tests pin
# the paths after it, so no root has a stored series here (`tests/conftest.py`).
pytestmark = pytest.mark.usefixtures("no_stored_futures_series")




@pytest.mark.parametrize("read", [
    lambda: market.futures_history("GC=F"),                   # no index proxy → no source at all
], ids=["futures-daily"])
def test_reads_only_a_retired_vendor_served_refuse_typed(read):
    with pytest.raises(provider_state.ProviderRetired):
        read()
