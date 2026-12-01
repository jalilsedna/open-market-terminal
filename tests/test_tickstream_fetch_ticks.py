"""`providers/tickstream/transport.fetch_ticks`, the REST `/v1/ticks` read.

Network-free: a fake opener (and, for the agent header, a real urllib OpenerDirector whose HTTPS
handler is replaced) — no socket, no key. FIXTURE PROVENANCE: the page body is SYNTHETIC, built from
the documented `/ticks` fields (`ts` µs, `price`, `size`, `side`). Nothing in the app calls the read
yet (pinned at the bottom); reconciling a loss window from it is the next T3 step.
"""
from __future__ import annotations

import ast
import io
import json
import urllib.error
import urllib.parse
import urllib.request
import urllib.response
from pathlib import Path

import pytest

from providers.tickstream import frames as tsf
from providers.tickstream import transport as tst

REPO = Path(__file__).resolve().parents[1]
KEY = "SECRET-TICKSTREAM-KEY-0123"
PAGE = json.dumps({"ticks": [{"ts": 1_760_700_000_123_456, "price": "21000.25", "size": "2", "side": "buy"},
                             {"ts": 1_760_700_001_000_000, "price": "21000.5", "size": "1", "side": "sell"}]})


class _Resp:
    def __init__(self, body: str) -> None:
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return self.body.encode()


def test_one_page_is_read_with_the_documented_parameters_and_the_key_only_as_a_bearer_header():
    seen = {}

    def opener(req, timeout):
        seen.update(url=req.full_url, auth=req.get_header("Authorization"), timeout=timeout)
        return _Resp(PAGE)

    body = tst.fetch_ticks("NQ", 1_760_700_000, limit=500, opener=opener, key_reader=lambda: KEY)
    assert body == PAGE
    url = urllib.parse.urlsplit(seen["url"])
    assert f"{url.scheme}://{url.netloc}{url.path}" == "https://api.tick-stream.xyz/v1/ticks"
    assert urllib.parse.parse_qs(url.query) == {"symbol": ["NQ"], "start": ["1760700000"], "limit": ["500"]}
    assert seen["auth"] == f"Bearer {KEY}" and KEY not in seen["url"] and seen["timeout"] == 10.0
    page = tsf.parse_ticks_page(json.loads(body))
    assert [r["ts_us"] for r in page["rows"]] == [1_760_700_000_123_456, 1_760_700_001_000_000]


def test_the_read_identifies_itself_never_as_python_urllib():
    """Same edge rule as `/symbols` (Cloudflare 1010 on urllib's default agent, vendor 2026-10-17)."""
    seen = {}

    class Capture(urllib.request.BaseHandler):
        handler_order = 100

        def https_open(self, req):
            seen["headers"] = {k.lower(): v for k, v in req.header_items()}
            resp = urllib.response.addinfourl(io.BytesIO(PAGE.encode()), {}, req.full_url, code=200)
            resp.msg = "OK"
            return resp

    tst.fetch_ticks("NQ", 0, opener=urllib.request.build_opener(Capture).open, key_reader=lambda: KEY)
    assert seen["headers"]["user-agent"] == "market-terminal/1.0"
    assert not any("python-urllib" in v.lower() for v in seen["headers"].values())


@pytest.mark.parametrize("kw", [{"symbol": "nq"}, {"symbol": "NQ/X"}, {"symbol": "TOOLONG"}, {"start_s": -1},
                                {"start_s": 1.5}, {"start_s": True}, {"limit": 0},
                                {"limit": tst.TICKS_MAX_LIMIT + 1}])
def test_arguments_outside_the_documented_contract_are_refused_before_any_request(kw):
    args = {"symbol": "NQ", "start_s": 0, **kw}
    with pytest.raises(ValueError):
        tst.fetch_ticks(args.pop("symbol"), args.pop("start_s"), **args, opener=pytest.fail,
                        key_reader=lambda: KEY)


def test_no_key_means_no_request():
    with pytest.raises(tst.TransportError, match="TICKSTREAM_API_KEY"):
        tst.fetch_ticks("NQ", 0, opener=pytest.fail, key_reader=lambda: None)


def test_a_refusal_or_failure_has_a_fixed_reason_with_no_key_or_url():
    def refused(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 403, f"denied {req.full_url}", {}, None)

    with pytest.raises(tst.TransportError) as exc:
        tst.fetch_ticks("NQ", 0, opener=refused, key_reader=lambda: KEY)
    assert exc.value.reason == "ticks read refused (HTTP 403)" and exc.value.status == 403

    def broken(req, timeout):
        raise OSError(f"cannot reach {req.full_url} with {KEY}")

    with pytest.raises(tst.TransportError) as exc:
        tst.fetch_ticks("NQ", 0, opener=broken, key_reader=lambda: KEY)
    assert exc.value.reason == "ticks read failed (OSError)"
    assert KEY not in str(exc.value) and "http" not in str(exc.value)


def test_only_the_named_consumers_call_the_ticks_read():
    """Two callers: the shared feed runtime's bar verifier, built only when the
    feed runs (always on), and the order-flow tape (`dataservices/tickstream_tape.py`),
    the one futures order-flow tape, read when the reader is the operator's own
    tenant. The owner-only `/tickstream/nq/ticks-order` measurement went out with the NQ collector.
    Any other call would be a provider request nobody approved."""
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests"}
    users = []
    for p in REPO.rglob("*.py"):
        rel = p.relative_to(REPO)
        if set(rel.parts) & skip or rel.as_posix() == "providers/tickstream/transport.py":
            continue
        for node in ast.walk(ast.parse(p.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Attribute) and node.attr == "fetch_ticks":
                users.append(rel.as_posix())
            elif isinstance(node, ast.Name) and node.id == "fetch_ticks":
                users.append(rel.as_posix())
            elif isinstance(node, ast.ImportFrom) and any(a.name == "fetch_ticks" for a in node.names):
                users.append(rel.as_posix())          # an aliased import is still a caller
    assert sorted(set(users)) == ["dataservices/tickstream_runtime.py", "dataservices/tickstream_tape.py"]
