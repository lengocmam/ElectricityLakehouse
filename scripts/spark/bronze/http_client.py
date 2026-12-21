"""Shared HTTP client, TLS helpers, Retry-After parsing, and payload validation for Bronze."""

from __future__ import annotations

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import math
import ssl

import requests
from requests.adapters import HTTPAdapter
import urllib3
from urllib3.util.ssl_ import create_urllib3_context

DEFAULT_BROWSER_HEADERS: dict[str, str] = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/151.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8",
}

_CAPTCHA_MARKERS = ("cloudflare", "captcha", "just a moment...")
_MAINTENANCE_MARKERS = (
    "hệ thống đang bảo trì",
    "đang bảo trì",
    "hệ thống bảo trì",
    "maintenance",
)


class LegacyTlsAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        """Initialize the connection pool manager with legacy TLS settings."""
        context = create_urllib3_context(ciphers="DEFAULT:@SECLEVEL=1")
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        kwargs["ssl_context"] = context
        return super().init_poolmanager(*args, **kwargs)


def create_legacy_tls_session(url_prefix: str) -> requests.Session:
    """Create a requests session configured with legacy TLS for older servers."""
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    session = requests.Session()
    session.mount(url_prefix, LegacyTlsAdapter())
    session.verify = False
    return session


def parse_retry_after(header_value: str | None, *, strict: bool = False) -> float | None:
    """Parse HTTP Retry-After header (seconds or RFC 2822 HTTP-date) into wait seconds."""
    if not header_value:
        return None
    try:
        wait = float(header_value)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(header_value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            wait = (retry_at - datetime.now(timezone.utc)).total_seconds()
        except (TypeError, ValueError):
            if strict:
                raise RuntimeError("INVALID_RETRY_AFTER") from None
            return None

    if not math.isfinite(wait):
        if strict:
            return wait
        return None
    return wait if strict else max(wait, 0.0)


def validate_payload_common(
    text: str | None,
    *,
    expect_json: bool = False,
    min_length: int = 50,
) -> tuple[bool, str | None]:
    """Check raw response text for empty body, captcha, maintenance, or unexpected HTML."""
    if not text or len(text.strip()) < min_length:
        return False, "PAYLOAD_EMPTY"

    stripped = text.strip()
    if expect_json and not stripped.startswith("<"):
        return True, None

    lower_text = stripped.lower()
    if any(marker in lower_text for marker in _CAPTCHA_MARKERS):
        return False, "CAPTCHA_PAGE"
    if any(marker in lower_text for marker in _MAINTENANCE_MARKERS):
        return False, "MAINTENANCE_PAGE"
    if expect_json:
        return False, "HTML_RESPONSE_EXPECTED_JSON"
    return True, None
