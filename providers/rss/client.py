"""RSS 2.0, RSS 1.0 (RDF) and Atom client (MAR-195). Python standard library only.

`parse` reads the items of one feed document. Each item is
`{"title", "url", "published", "summary"}`. `published` is an aware UTC ISO time, or None when the
feed gives no date or a date without a time zone. A date without a zone is not placed in time,
so it is not shown as fresh (safety rule 4).

A document that declares an entity (`<!ENTITY`) is refused before it is parsed.
"""
from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

_TIMEOUT_S = 10.0
_MAX_BYTES = 3 * 1024 * 1024
# A named client. Some edges refuse a library's default User-Agent (TickStream incident, PR #1629).
_HEADERS = {"User-Agent": "MarketTerminal-RSS/1.0",
            "Accept": "application/rss+xml, application/atom+xml, application/xml;q=0.9, text/xml;q=0.8"}
_TAG = re.compile(r"<[^>]+>")
_SPACE = re.compile(r"\s+")


class RssError(RuntimeError):
    """A feed download or parse failed. The message is short and holds no URL."""


def _local(tag: Any) -> str:
    return tag.rsplit("}", 1)[-1].lower() if isinstance(tag, str) else ""


def _text(value: str | None) -> str | None:
    if not value:
        return None
    clean = _SPACE.sub(" ", _TAG.sub(" ", value)).strip()
    return clean or None


def _date(raw: str | None) -> str | None:
    """An aware UTC ISO time, or None (no date, no zone, or not a date)."""
    if not raw or not raw.strip():
        return None
    raw = raw.strip()
    dt: datetime | None = None
    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError, OverflowError):
        try:
            dt = datetime.fromisoformat(raw[:-1] + "+00:00" if raw.endswith("Z") else raw)
        except (ValueError, OverflowError):
            return None
    if dt is None or dt.tzinfo is None:
        return None
    try:
        return dt.astimezone(UTC).isoformat()
    except (OverflowError, ValueError):
        return None


def _web_url(value: str | None) -> str | None:
    """Only an http or https link. A `javascript:` or other scheme is dropped."""
    value = (value or "").strip()
    return value if value.lower().startswith(("http://", "https://")) else None


def _child(el: ET.Element, *names: str) -> ET.Element | None:
    for c in el:
        if _local(c.tag) in names:
            return c
    return None


def _item(el: ET.Element) -> dict[str, Any] | None:
    title_el = _child(el, "title")
    title = _text("".join(title_el.itertext())) if title_el is not None else None
    url = None
    for c in el:
        if _local(c.tag) != "link":
            continue
        href = c.get("href")
        rel = c.get("rel") or "alternate"
        if href and rel == "alternate":
            url = _web_url(href)
            break
        if not href and c.text and c.text.strip():
            url = _web_url(c.text)
            break
    date_el = _child(el, "pubdate", "published", "updated", "date", "issued")
    summary_el = _child(el, "description", "summary")
    summary = _text("".join(summary_el.itertext())) if summary_el is not None else None
    if not title and not url:
        return None
    return {"title": title, "url": url,
            "published": _date(date_el.text if date_el is not None else None),
            "summary": summary[:400] if summary else None}


def parse(document: bytes | str) -> list[dict[str, Any]]:
    """The items of one RSS or Atom document, in document order."""
    body = document if isinstance(document, bytes) else document.encode("utf-8", "ignore")
    # The whole body: a long comment before the DOCTYPE must not hide a declaration (review B1).
    if b"<!ENTITY" in body.upper():
        raise RssError("feed declares an XML entity")
    try:
        root = ET.fromstring(document)
    except ET.ParseError:
        raise RssError("feed is not valid XML") from None
    if _local(root.tag) not in ("rss", "feed", "rdf"):
        raise RssError("document is not an RSS or Atom feed")
    items = [_item(el) for el in root.iter() if _local(el.tag) in ("item", "entry")]
    return [i for i in items if i is not None]


def fetch(url: str) -> list[dict[str, Any]]:
    """Download and parse one feed."""
    import httpx  # noqa: PLC0415 — lazy: only needed at fetch time

    chunks: list[bytes] = []
    size = 0
    try:
        # Streamed: the cap counts decoded bytes, so a small compressed body cannot expand past it.
        with httpx.stream("GET", url, timeout=_TIMEOUT_S, follow_redirects=True, headers=_HEADERS) as resp:
            if resp.status_code >= 400:
                raise RssError(f"HTTP {resp.status_code}")
            for chunk in resp.iter_bytes():
                size += len(chunk)
                if size > _MAX_BYTES:
                    raise RssError("feed is larger than 3 MB")
                chunks.append(chunk)
    except httpx.HTTPError as exc:
        raise RssError(type(exc).__name__) from None
    return parse(b"".join(chunks))
