"""Central configuration.

This module loads the settings and the provider API keys from the environment and from a local
`.env` file. The file is ignored by git and is never committed.
A key that is absent is `None`. Code never turns an absent key into zero or an empty value.
"""

from __future__ import annotations

import threading

from pydantic_settings import BaseSettings, SettingsConfigDict

#: The version of the app. The REST app and the MCP server report the same value.
APP_VERSION = "0.0.1"


class Settings(BaseSettings):
    """App and provider settings. They come from the environment and from `.env`.

    Every field is optional, so the app starts with no key. A feature without its key says "missing".
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # --- App ---
    app_name: str = "Open Market Terminal"

    # --- Auth ---
    # Bearer token for programmatic clients.
    auth_token: str | None = None
    # User name and password for the browser login page.
    admin_username: str = "admin"
    admin_password: str | None = None
    # With no credential set, the app is open. It then refuses to serve data (503)
    # unless this is true. True is for local use only.
    allow_keyless: bool = False
    # Signs the browser session cookie. Keep it stable, so that logins survive a restart.
    # It falls back to `auth_token`, then to `admin_password`.
    session_secret: str | None = None
    # False means that only an admin creates accounts.
    registration_open: bool = False

    # --- Cache warming ---
    # Minutes between two cache-warming cycles. 0 turns the warmer off.
    precache_interval_min: int = 30

    # --- MCP server ---
    # Host and port when the MCP server runs over HTTP.
    mcp_host: str = "127.0.0.1"
    mcp_port: int = 8001

    # --- Data providers ---
    # Seconds that `dataservices.fetch.with_timeout` waits for a provider route.
    # A value of 0 or less turns the guard off.
    obb_fetch_timeout: float = 45.0

    # --- Storage ---
    # SQLite file. Point it at a mounted volume if the host removes files on deploy.
    db_path: str = "cache/data/terminal.db"
    # The futures instrument master. Empty means `instruments.db` next to `db_path`.
    # A reader without the store refuses with `store_missing`.
    instruments_db_path: str = ""

    # --- Provider keys. Each one is optional. A key that is absent gives "missing". ---
    # Alpaca paper key pair. The market data reader refuses a key that is not a paper key.
    alpaca_api_key: str | None = None
    alpaca_api_secret: str | None = None
    alpaca_api_base: str = "https://paper-api.alpaca.markets"
    # FRED macro series.
    fred_api_key: str | None = None
    # EIA Open Data v2. The key is free. Weekly US crude stocks.
    eia_api_key: str | None = None
    # Twelve Data REST and streaming. The free tier gives 8 credits a minute and 800 a day.
    # The Grow plan gives 55 credits a minute. Without the key, the chains skip this source.
    twelvedata_api_key: str | None = None
    # SentiSense fundamentals.
    sentisense_api_key: str | None = None
    # TickStream shared feed. The key is never logged.
    tickstream_api_key: str | None = None
    # Comma-separated roots, for example "NQ,ES". Empty means the shared feed stays off.
    tickstream_feed_roots: str = ""
    # OANDA price stream and candles. `oanda_env` is `practice` or `live`.
    # The adapter reads prices only. It has no order path.
    oanda_api_token: str | None = None
    oanda_account_id: str | None = None
    oanda_env: str = "practice"
    # Futures contract identity. Off: each reader keeps its own contract pick.
    # On: a reader uses a contract only when it is the resolved one.
    futures_contract_identity_v2: bool = False

    # --- Watchdogs ---
    # Import the native-extension libraries on the main thread at startup.
    native_preload: bool = True
    # Seconds with no Python thread running before every thread stack goes to the log. 0 turns it off.
    wedge_watchdog_s: int = 120
    # True also ends the process on a wedge, so that the container manager restarts it.
    wedge_watchdog_exit: bool = False
    # Log one block when the memory size rises by this many MiB inside 120 seconds. 0 turns it off.
    memory_watch_jump_mib: int = 500
    # The slow trigger: the same block when the memory size rises by this many MiB inside the window.
    # It starts after the warm-up and writes at most this many blocks each UTC day. 0 turns it off.
    memory_watch_slow_mib: int = 50
    memory_watch_slow_window_s: int = 1800
    memory_watch_warmup_s: int = 300
    memory_watch_slow_blocks_per_day: int = 6
    # One timeline line every this many seconds. 0 turns it off.
    memory_watch_timeline_s: int = 60

    # --- Databento ---
    # Historical data. Every pull costs credits.
    databento_api_key: str | None = None
    # Pull cap for each day. 0 means no cap.
    databento_max_pulls_per_day: int = 0
    # Comma-separated roots or tickers. Empty means every symbol.
    databento_symbol_allowlist: str | None = None

    # Source of the VIX futures curve: `cboe`, `databento` or `none`.
    # An empty value means `cboe`. Any other value is a configuration error, and the curve says so.
    vx_curve_source: str = "cboe"

    @property
    def alpaca_enabled(self) -> bool:
        """Whether the Alpaca paper key pair is set."""
        return bool(self.alpaca_api_key and self.alpaca_api_secret)

    @property
    def auth_enabled(self) -> bool:
        """Whether access control is on. It is on when a Bearer token or an admin password is set."""
        return bool(self.auth_token or self.admin_password)

    def configured_providers(self) -> dict[str, bool]:
        """Map each provider to whether its key is set."""
        return {
            "fred": bool(self.fred_api_key),
            "eia": bool(self.eia_api_key),
            "twelvedata": bool(self.twelvedata_api_key),
            "alpaca": self.alpaca_enabled,
            "oanda": bool(self.oanda_api_token and self.oanda_account_id),
            "sentisense": bool(self.sentisense_api_key),
        }


#: Fields that a value stored in the database may override.
OVERRIDABLE_FIELDS: frozenset[str] = frozenset(
    {
        "fred_api_key",
        "alpaca_api_key",
        "alpaca_api_secret",
        "databento_api_key",
        "databento_max_pulls_per_day",
        "databento_symbol_allowlist",
        "vx_curve_source",
    }
)

#: Settings that the app removed. `app/db.init_db` deletes their stored values on each boot.
#: The public app has none.
RETIRED_SETTING_FIELDS: tuple[str, ...] = ()


def _coerce_override(annotation: object, value: object) -> object:
    """Coerce a stored override to the declared type of its field.

    The database stores each override as text. Pydantic does not validate a plain `setattr`.
    Only a number or a boolean is coerced. A text field passes unchanged.
    The function raises when the value does not fit, so that the caller keeps the default.
    """
    import typing

    base = annotation
    args = typing.get_args(annotation)
    if args:
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            base = non_none[0]
    if base is bool:
        return value.strip().lower() in {"1", "true", "yes", "on"} if isinstance(value, str) else bool(value)
    if base is int:
        return int(value)
    if base is float:
        return float(value)
    return value


def _apply_overrides(settings: Settings) -> None:
    """Put the stored overrides onto a new Settings object. The order is database, then env, then default.

    The function reads through an explicit `db_path`, so that `config` and `app.db` have no import cycle.
    """
    try:
        from app import db

        overrides = db.settings_overrides(settings.db_path)
    except Exception:  # noqa: BLE001 - no database yet, so env and `.env` still apply
        return
    for field, value in overrides.items():
        if field in OVERRIDABLE_FIELDS and value is not None:
            try:
                info = Settings.model_fields.get(field)
                coerced = _coerce_override(info.annotation, value) if info else value
                setattr(settings, field, coerced)
            except (ValueError, AttributeError, TypeError):  # the value does not fit, so keep the default
                pass


#: Guards `_SETTINGS` and `_GENERATION`. Hold it only around the assignments.
#: Never hold it across the `Settings()` build, which reads the database.
_SETTINGS_LOCK = threading.Lock()
_SETTINGS: Settings | None = None
#: Each `cache_clear()` adds one. A build that started under an older value is stale. It is not cached.
_GENERATION = 0


def get_settings() -> Settings:
    """Return the cached Settings: env defaults with the stored overrides on top.

    The cache is hand-made, because `lru_cache.cache_clear()` cannot cancel a call that is already running.
    A concurrent caller would insert its result after the clear, and the clear would be lost.
    The generation counter closes that gap. A build that started before a clear goes to its own caller.
    It is never published to the cache.
    """
    global _SETTINGS
    with _SETTINGS_LOCK:
        cached = _SETTINGS
        started_at = _GENERATION
    if cached is not None:
        return cached

    settings = Settings()
    _apply_overrides(settings)

    with _SETTINGS_LOCK:
        if _GENERATION != started_at:
            return settings
        if _SETTINGS is None:
            _SETTINGS = settings
        return _SETTINGS


def _settings_cache_clear() -> None:
    """Drop the cached Settings and make any build that is running stale."""
    global _SETTINGS, _GENERATION
    with _SETTINGS_LOCK:
        _SETTINGS = None
        _GENERATION += 1


get_settings.cache_clear = _settings_cache_clear  # type: ignore[attr-defined]


def reload_settings() -> None:
    """Drop the settings cache. The next `get_settings()` call reads the settings again."""
    get_settings.cache_clear()
