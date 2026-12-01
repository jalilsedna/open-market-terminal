"""No credential may reach a log record.

🔴 THIS DEFENDS A LEAK THAT ALREADY HAPPENED (2026-08-09). `httpx` logs every request URL at INFO,
providers put API keys in the query string, so every provider call wrote a live vendor key into the
container logs — and one was disclosed when a log excerpt was pasted into a chat while debugging
something unrelated. Nothing in our code chose to log a secret; it was a side effect of a
dependency's INFO logging, which is why it went unnoticed for so long.

The level change in `app/main.py` (httpx → WARNING) removes the noise. These tests defend the
GUARANTEE: that a credential is redacted wherever it appears, at any level, from any library,
including inside a traceback. A test that only checked the log level would pass while the next
dependency leaked.
"""

from __future__ import annotations

import io
import logging
import os
import subprocess
import sys
from pathlib import Path

import pytest

from app.log_redaction import SecretRedactingFilter, install, redact

#: Shaped like a real key (32 chars of base62) and visibly NOT one. 🔴 A test credential is invented,
#: never pasted from a log: a real key copied in as if it were made up would sit in git history.
FAKE_KEY = "FAKEvndKEYforTESTSonly0000000000"


# --------------------------------------------------------------------------- #
# The exact leak                                                               #
# --------------------------------------------------------------------------- #
def test_a_vendor_style_url_never_shows_its_key() -> None:
    """🔴 THE ACTUAL LINE THAT LEAKED, in the shape httpx logged it."""
    url = (
        "HTTP Request: GET https://financialmodelingprep.com/stable/"
        f"historical-price-eod/full?symbol=XAUUSD&from=2024-07-30&apikey={FAKE_KEY} "
        '"HTTP/1.1 200 OK"'
    )
    out = redact(url)

    assert FAKE_KEY not in out
    assert "apikey=***REDACTED***" in out


def test_redaction_keeps_the_line_useful() -> None:
    """Redaction, not deletion — the symbol, endpoint and status must survive for debugging."""
    out = redact(
        f"GET https://vendor.example.com/stable/quote?symbol=XAGUSD&apikey={FAKE_KEY} \"HTTP/1.1 200 OK\""
    )

    assert "symbol=XAGUSD" in out
    assert "quote" in out
    assert "200 OK" in out


@pytest.mark.parametrize(
    "param",
    ["apikey", "api_key", "apiKey", "key", "token", "access_token", "secret", "password"],
)
def test_every_known_credential_parameter_is_redacted(param: str) -> None:
    """One vendor uses `apikey`, FRED `api_key`, another vendor `apiKey` — one spelling covered is none."""
    assert FAKE_KEY not in redact(f"https://x.test/v1?{param}={FAKE_KEY}&symbol=EURUSD")


def test_a_bearer_token_is_redacted() -> None:
    """Our own per-user API keys travel as Bearer — a logged request header would disclose one."""
    out = redact(f"Authorization: Bearer mt_abc123_{FAKE_KEY}")

    assert FAKE_KEY not in out
    assert "Bearer ***REDACTED***" in out


# --------------------------------------------------------------------------- #
# Through the real logging machinery                                           #
# --------------------------------------------------------------------------- #
def test_the_filter_scrubs_a_record_emitted_by_a_library_logger() -> None:
    """End-to-end through `logging`, since that is where the leak actually occurred.

    It used to handle the record and assert nothing: now it reads what the
    handler actually wrote."""
    logger = logging.getLogger("httpx")
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.addFilter(SecretRedactingFilter())
    logger.addHandler(handler)
    try:
        handler.handle(
            logger.makeRecord(
                "httpx", logging.INFO, __file__, 1,
                "HTTP Request: GET https://vendor.example.com/q?apikey=%s", (FAKE_KEY,), None,
            )
        )
    finally:
        logger.removeHandler(handler)

    written = stream.getvalue()
    assert FAKE_KEY not in written
    assert "apikey=***REDACTED***" in written


def test_lazy_percent_args_cannot_smuggle_the_secret_through() -> None:
    """🔴 THE SUBTLE ONE. `logger.info("...%s", key)` leaves the secret in `record.args`.

    If the filter rewrote `record.msg` but left `args` intact, the handler would re-interpolate
    the ORIGINAL secret at format time and the redaction would be pure theatre.
    """
    record = logging.LogRecord(
        "httpx", logging.INFO, __file__, 1,
        "HTTP Request: GET https://vendor.example.com/q?apikey=%s", (FAKE_KEY,), None,
    )
    SecretRedactingFilter().filter(record)

    assert FAKE_KEY not in record.getMessage(), "the secret survived via record.args"
    assert FAKE_KEY not in str(record.args or ())


def test_a_traceback_carrying_a_url_is_scrubbed() -> None:
    """A provider exception often embeds the request URL — `exc_text` needs the same treatment."""
    record = logging.LogRecord("x", logging.ERROR, __file__, 1, "boom", (), None)
    record.exc_text = f"ConnectError: GET https://vendor.example.com/q?apikey={FAKE_KEY}"

    SecretRedactingFilter().filter(record)

    assert FAKE_KEY not in record.exc_text


def test_a_record_with_no_secret_is_left_alone() -> None:
    """Redaction must not churn ordinary lines — a noisy filter gets turned off."""
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "precache: warmed %d/%d", (18, 18), None)
    SecretRedactingFilter().filter(record)

    assert record.getMessage() == "precache: warmed 18/18"


def test_the_filter_never_drops_a_record() -> None:
    """It redacts; it does not suppress. A swallowed log is its own outage."""
    record = logging.LogRecord("x", logging.INFO, __file__, 1, f"apikey={FAKE_KEY}", (), None)

    assert SecretRedactingFilter().filter(record) is True


def test_install_is_idempotent() -> None:
    """Startup may run twice under a reloader; a handler must not collect duplicate filters."""
    logger = logging.getLogger("test-redaction-install")
    logger.addHandler(logging.StreamHandler())
    try:
        install(logger)
        install(logger)
        filters = [f for h in logger.handlers for f in h.filters
                   if isinstance(f, SecretRedactingFilter)]
        assert len(filters) == 1
    finally:
        logger.handlers.clear()


def test_a_malformed_record_does_not_break_logging(caplog) -> None:
    """Logging must never be the thing that crashes a request. Bad args → pass it through."""
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "%d items", ("not-an-int",), None)

    assert SecretRedactingFilter().filter(record) is True


def test_the_app_actually_installs_the_filter_and_quiets_the_url_loggers() -> None:
    """The filter is worthless if startup never installs it.

    Source-level because the wiring lives in the lifespan, which needs a running app to execute
    — and the failure mode being guarded is someone deleting the call, not it misbehaving.
    """
    import inspect

    import app.main as main

    src = inspect.getsource(main.lifespan)

    assert "install_redaction()" in src, "startup must install the redaction filter"
    assert "quiet_url_loggers()" in src, "the httpx URL loggers must be quieted at startup"


# --------------------------------------------------------------------------- #
# The FIRST rendering of a traceback                                           #
# --------------------------------------------------------------------------- #
# A plain `logger.exception(...)` carries `exc_info`; the stdlib Formatter renders `exc_text` AFTER
# the handler's filters run, so the first handler printed the traceback raw. Every secret below is
# the invented FAKE_KEY above, never a real credential.
ROOT = Path(__file__).resolve().parents[1]
_LEAKY_URL = f"https://vendor.test/stable/quote?symbol=EURUSD&apikey={FAKE_KEY}"


@pytest.fixture
def capture():
    """A fresh logger whose handlers write to strings, with the filter installed through
    `install()` — the same path startup uses. Handlers are removed afterwards."""
    made: list[logging.Logger] = []
    saved_last_resort = list(logging.lastResort.filters) if logging.lastResort else []

    def _make(name: str, n_handlers: int = 1) -> tuple[logging.Logger, list[io.StringIO]]:
        logger = logging.getLogger(name)
        logger.handlers.clear()
        logger.propagate = False
        logger.setLevel(logging.DEBUG)
        streams = []
        for _ in range(n_handlers):
            stream = io.StringIO()
            logger.addHandler(logging.StreamHandler(stream))
            streams.append(stream)
        install(logger)
        made.append(logger)
        return logger, streams

    yield _make
    for logger in made:
        logger.handlers.clear()
    if logging.lastResort is not None:
        logging.lastResort.filters[:] = saved_last_resort


def test_the_first_logger_exception_traceback_is_redacted(capture) -> None:
    """🔴 THE DEFECT. The filter only scrubbed an `exc_text` that was already rendered."""
    logger, (out,) = capture("t58.first")
    try:
        raise ConnectionError(f"GET {_LEAKY_URL}")
    except ConnectionError:
        logger.exception("provider call failed")

    text = out.getvalue()
    assert "Traceback (most recent call last)" in text and "ConnectionError" in text
    assert FAKE_KEY not in text
    assert "apikey=***REDACTED***" in text


def test_every_handler_writes_a_clean_traceback(capture) -> None:
    """The leak's signature: the FIRST handler printed the raw traceback, later ones got the
    cached text after their own filter scrubbed it. Both must be clean."""
    logger, (first, second) = capture("t58.two", n_handlers=2)
    try:
        raise ConnectionError(f"GET {_LEAKY_URL}")
    except ConnectionError:
        logger.exception("provider call failed")

    for i, out in enumerate((first, second), start=1):
        assert "ConnectionError" in out.getvalue(), f"handler {i} rendered no traceback"
        assert FAKE_KEY not in out.getvalue(), f"handler {i} printed the secret"


@pytest.mark.parametrize("link", ["explicit cause", "implicit context"])
def test_a_chained_exception_is_redacted_in_every_part(capture, link: str) -> None:
    logger, (out,) = capture(f"t58.chain.{link.split()[0]}")
    try:
        try:
            raise ValueError(f"inner GET {_LEAKY_URL}")
        except ValueError as inner:
            if link == "explicit cause":
                raise RuntimeError(f"outer GET {_LEAKY_URL}") from inner
            raise RuntimeError(f"outer GET {_LEAKY_URL}")  # noqa: B904 — the implicit context
    except RuntimeError:
        logger.exception("chained failure")

    text = out.getvalue()
    assert "ValueError" in text and "RuntimeError" in text, "both parts of the chain rendered"
    assert FAKE_KEY not in text
    assert text.count("apikey=***REDACTED***") >= 2


def test_raise_from_none_still_hides_the_suppressed_context(capture) -> None:
    """Rendering inside the filter must honour `raise … from None` exactly as the stdlib does.
    Green on today's code by design: it pins that the fix does not resurrect the context."""
    logger, (out,) = capture("t58.fromnone")
    try:
        try:
            raise ValueError(f"inner GET {_LEAKY_URL}")
        except ValueError:
            raise RuntimeError("outer, no secret here") from None
    except RuntimeError:
        logger.exception("suppressed context")

    text = out.getvalue()
    assert "RuntimeError: outer, no secret here" in text
    assert "ValueError" not in text and "During handling" not in text
    assert FAKE_KEY not in text


def test_stack_info_is_redacted(capture) -> None:
    logger, (out,) = capture("t58.stack")
    record = logger.makeRecord("t58.stack", logging.WARNING, __file__, 1, "slow call", (), None,
                               sinfo=f'Stack (most recent call last):\n  File "x.py", line 1\n'
                                     f"    get('{_LEAKY_URL}')")
    logger.handle(record)

    text = out.getvalue()
    assert "Stack (most recent call last)" in text
    assert FAKE_KEY not in text and "apikey=***REDACTED***" in text


def test_lazy_args_and_the_traceback_are_both_redacted(capture) -> None:
    logger, (out,) = capture("t58.lazy")
    try:
        raise ConnectionError(f"GET {_LEAKY_URL}")
    except ConnectionError:
        logger.exception("GET %s failed", _LEAKY_URL)

    text = out.getvalue()
    assert "ConnectionError" in text
    assert FAKE_KEY not in text
    assert text.count("apikey=***REDACTED***") >= 2   # the message line and the traceback


def test_a_clean_traceback_is_byte_identical_to_the_stdlib_rendering(capture) -> None:
    """Redaction must not change a traceback that holds no secret. Green on today's code by
    design: it fails the day the rendering inside the filter diverges from a handler's own."""
    logger, (filtered,) = capture("t58.clean")
    plain = io.StringIO()
    plain_handler = logging.StreamHandler(plain)        # no filter: the stdlib rendering
    try:
        raise ValueError("an ordinary failure with no secret")
    except ValueError:
        exc = sys.exc_info()
        rec_a = logger.makeRecord("t58.clean", logging.ERROR, __file__, 1, "boom", (), exc)
        rec_b = logger.makeRecord("t58.clean", logging.ERROR, __file__, 1, "boom", (), exc)
    logger.handle(rec_a)
    plain_handler.handle(rec_b)

    assert "Traceback (most recent call last)" in plain.getvalue()
    assert filtered.getvalue() == plain.getvalue()


def _run_python(code: str, *args: str, tmp_path: Path) -> subprocess.CompletedProcess:
    """A fresh interpreter: the only state that reproduces an unconfigured process's logging.
    Mirrors tests/test_ingest_cli_logging.py — no network, no store."""
    env = {"PATH": "", "SYSTEMROOT": os.environ.get("SYSTEMROOT", ""), "PYTHONPATH": str(ROOT),
           "DB_PATH": str(tmp_path / "t.db"), "PYTHONIOENCODING": "utf-8"}
    return subprocess.run([sys.executable, "-c", code, *args], cwd=ROOT, env=env,
                          capture_output=True, text=True, encoding="utf-8", timeout=60)


_CLI_DRIVER = r'''
import logging, sys
from app.log_redaction import configure_cli
configure_cli()
log = logging.getLogger("t58.cli")
try:
    raise ConnectionError("GET " + sys.argv[1])
except ConnectionError:
    log.exception("ingest failed")
'''


def test_configure_cli_redacts_a_fresh_logger_exception(tmp_path: Path) -> None:
    """The offline ingests (the data-refresh scripts) log through `configure_cli` in their own
    process; a traceback there reached journald raw."""
    proc = _run_python(_CLI_DRIVER, _LEAKY_URL, tmp_path=tmp_path)
    out = proc.stdout + proc.stderr

    assert proc.returncode == 0, out
    assert "ConnectionError" in out, out
    assert FAKE_KEY not in out
    assert "apikey=***REDACTED***" in out


# --------------------------------------------------------------------------- #
# The handler of last resort                                                   #
# --------------------------------------------------------------------------- #
# Nothing in the app gives the ROOT logger a handler and uvicorn configures only its own loggers,
# so app and service loggers (`app.errors`, `services.*`) end in `logging.lastResort`.
_LAST_RESORT_DRIVER = r'''
import logging, sys
from app.log_redaction import install
log = logging.getLogger("t58.unconfigured.child")
chain = [log, logging.getLogger("t58.unconfigured"), logging.getLogger("t58"), logging.getLogger()]
assert not any(lg.handlers for lg in chain), "a handler exists: lastResort would not be used"
install()
install()
try:
    raise ConnectionError("GET " + sys.argv[1])
except ConnectionError:
    log.exception("provider call failed for %s", sys.argv[1])
'''


def test_a_logger_with_no_handlers_reaches_last_resort_redacted(tmp_path: Path) -> None:
    """🔴 Real routing, not a direct `lastResort.handle()`: a named logger with no handler on
    itself or any ancestor, in a fresh process, after `install()` (twice)."""
    proc = _run_python(_LAST_RESORT_DRIVER, _LEAKY_URL, tmp_path=tmp_path)

    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "ConnectionError" in proc.stderr, "lastResort did not emit the record"
    assert FAKE_KEY not in proc.stderr + proc.stdout
    assert proc.stderr.count("apikey=***REDACTED***") >= 2   # message and traceback


def test_install_covers_last_resort_exactly_once(capture) -> None:
    logger, _ = capture("t58.lastresort.count")
    install(logger)
    install(logger)
    assert logging.lastResort is not None
    assert sum(isinstance(f, SecretRedactingFilter) for f in logging.lastResort.filters) == 1


def test_install_tolerates_last_resort_being_none(monkeypatch) -> None:
    """`logging.lastResort` is a public, assignable attribute; some hosts set it to None."""
    monkeypatch.setattr(logging, "lastResort", None)
    logger = logging.getLogger("t58.lastresort.none")
    logger.addHandler(logging.StreamHandler(io.StringIO()))
    try:
        assert install(logger) >= 1
        assert install(logger) == 0
    finally:
        logger.handlers.clear()


# --------------------------------------------------------------------------- #
# When rendering or redaction fails: never the raw text                         #
# --------------------------------------------------------------------------- #
def test_a_malformed_record_never_prints_its_arguments(capture, capsys) -> None:
    """A message whose args do not fit its format cannot be redacted. Left alone, the handler's
    own error path (`Handler.handleError`) printed the raw template AND arguments to stderr."""
    logger, (out,) = capture("t58.malformed")
    logger.handle(logger.makeRecord("t58.malformed", logging.ERROR, __file__, 1,
                                    "%d items from %s", ("not-an-int", _LEAKY_URL), None))

    written = out.getvalue() + capsys.readouterr().err
    assert FAKE_KEY not in written
    assert "log message withheld" in written
    assert "--- Logging error ---" not in written


@pytest.mark.parametrize("failure", ["redaction raises", "rendering raises"])
def test_a_failure_writes_a_fixed_placeholder_never_the_raw_traceback(
        capture, capsys, monkeypatch, failure: str) -> None:
    """If the traceback cannot be rendered or redacted, the record keeps its slot with a fixed
    placeholder, and nothing downstream re-renders the raw traceback from `exc_info`."""
    from app import log_redaction

    def boom(*_a, **_k):
        raise RuntimeError("simulated failure")

    if failure == "redaction raises":
        monkeypatch.setattr(log_redaction, "redact", boom)
    else:
        monkeypatch.setattr(log_redaction._TRACEBACK_FORMATTER, "formatException", boom)
    logger, (out,) = capture(f"t58.fail.{failure.split()[0]}")
    try:
        raise ConnectionError(f"GET {_LEAKY_URL}")
    except ConnectionError:
        logger.exception("provider call failed")

    written = out.getvalue() + capsys.readouterr().err
    assert FAKE_KEY not in written
    assert "traceback withheld" in written
    assert "Traceback (most recent call last)" not in written
    assert "--- Logging error ---" not in written


def _redact_always_fails(monkeypatch) -> None:
    from app import log_redaction

    def boom(*_a, **_k):
        raise RuntimeError("simulated failure")

    monkeypatch.setattr(log_redaction, "redact", boom)


def test_an_already_rendered_traceback_that_cannot_be_redacted_is_withheld(
        capture, capsys, monkeypatch) -> None:
    """The branch where `exc_text` was ALREADY rendered (raw) before redaction failed: the raw
    text must be replaced, not left in place."""
    _redact_always_fails(monkeypatch)
    logger, (out,) = capture("t58.fail.prerendered")
    record = logger.makeRecord("t58.fail.prerendered", logging.ERROR, __file__, 1, "boom", (), None)
    record.exc_text = f"ConnectionError: GET {_LEAKY_URL}"
    logger.handle(record)

    written = out.getvalue() + capsys.readouterr().err
    assert FAKE_KEY not in written
    assert "traceback withheld" in written


def test_a_stack_that_cannot_be_redacted_is_withheld(capture, capsys, monkeypatch) -> None:
    _redact_always_fails(monkeypatch)
    logger, (out,) = capture("t58.fail.stack")
    record = logger.makeRecord("t58.fail.stack", logging.WARNING, __file__, 1, "slow call", (),
                               None, sinfo=f"Stack (most recent call last):\n    get('{_LEAKY_URL}')")
    logger.handle(record)

    written = out.getvalue() + capsys.readouterr().err
    assert FAKE_KEY not in written
    assert "stack withheld" in written
    assert "Stack (most recent call last)" not in written
