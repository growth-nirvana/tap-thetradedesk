"""The Trade Desk API v3 client: sign-in, paged queries, retries and call metrics.

Never logs a credential or a token. Each call's method, path, status and duration are counted, and
every retry and failure is logged with its reason, so a run shows what it asked for and why it
ended.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator

import requests

DEFAULT_API_URL = "https://api.thetradedesk.com/v3"
DEFAULT_USER_AGENT = "tap-thetradedesk"
# TTD's query endpoints take up to 100 items a page.
PAGE_SIZE = 100
# Tokens from POST /authentication last this long; a new one is made before it ends.
TOKEN_MINUTES = 1440
RETRY_STATUSES = {429, 500, 502, 503, 504}
MAX_ATTEMPTS = 6
TIMEOUT_SECONDS = 120


class TTDAuthError(RuntimeError):
    """The Trade Desk refused the sign-in (login and password, or API token)."""


class TTDRequestError(RuntimeError):
    """A call failed after its retries; the message names the call, never a secret."""

    def __init__(self, method: str, path: str, status: int | None, detail: str) -> None:
        self.status = status
        super().__init__(f"The Trade Desk {method} {path} failed ({status if status is not None else 'no answer'}): {detail}")


@dataclass
class CallStats:
    """What the client did: calls per endpoint and status, retries, seconds spent."""

    calls: Counter = field(default_factory=Counter)
    retries: Counter = field(default_factory=Counter)
    seconds: float = 0.0
    lock: threading.Lock = field(default_factory=threading.Lock)

    def add(self, key: str, status: int | None, seconds: float) -> None:
        with self.lock:
            self.calls[f"{key} {status}"] += 1
            self.seconds += seconds

    def retry(self, key: str, reason: str) -> None:
        with self.lock:
            self.retries[f"{key} {reason}"] += 1

    def summary(self) -> dict[str, Any]:
        with self.lock:
            return {
                "calls": sum(self.calls.values()),
                "by_endpoint": dict(sorted(self.calls.items())),
                "retries": dict(sorted(self.retries.items())),
                "seconds_in_calls": round(self.seconds, 1),
            }


def _endpoint_key(method: str, path: str) -> str:
    """The endpoint without its ids (GET /bidlist/123 -> GET /bidlist/{id}), for counting."""
    parts = [p for p in path.split("/") if p]
    if method == "GET" and len(parts) >= 2:  # noqa: PLR2004 - /<entity>/<id>
        parts = [*parts[:-1], "{id}"]
    return f"{method} /{'/'.join(parts)}"


class TTDClient:
    """One signed-in session. Thread-safe: calls may run side by side."""

    def __init__(
        self,
        *,
        api_token: str | None = None,
        login: str | None = None,
        password: str | None = None,
        api_url: str = DEFAULT_API_URL,
        user_agent: str = DEFAULT_USER_AGENT,
        logger: logging.Logger | None = None,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not api_token and not (login and password):
            raise TTDAuthError("The Trade Desk needs an API token, or an API login and password")
        self._api_token = api_token
        self._login = login
        self._password = password
        self.api_url = api_url.rstrip("/")
        self.user_agent = user_agent
        self.logger = logger or logging.getLogger("tap-thetradedesk")
        self.session = session or requests.Session()
        self._sleep = sleep
        self._token: str | None = api_token
        self._token_expires: float = float("inf") if api_token else 0.0
        self._token_lock = threading.Lock()
        self.stats = CallStats()

    # --- sign-in -------------------------------------------------------------------------------

    def _auth_token(self) -> str:
        with self._token_lock:
            if self._token and time.monotonic() < self._token_expires:
                return self._token
            started = time.monotonic()
            try:
                response = self.session.post(
                    f"{self.api_url}/authentication",
                    json={"Login": self._login, "Password": self._password, "TokenExpirationInMinutes": TOKEN_MINUTES},
                    headers={"User-Agent": self.user_agent},
                    timeout=TIMEOUT_SECONDS,
                )
            except requests.RequestException as exc:
                raise TTDAuthError(f"The Trade Desk didn't answer the sign-in ({type(exc).__name__})") from None
            self.stats.add("POST /authentication", response.status_code, time.monotonic() - started)
            if response.status_code != 200:  # noqa: PLR2004
                raise TTDAuthError(
                    f"The Trade Desk refused the API login and password ({response.status_code}); check them on the sign-in page"
                )
            token = (response.json() or {}).get("Token")
            if not token:
                raise TTDAuthError("The Trade Desk's sign-in returned no token")
            self._token = token
            # Renew an hour before TTD's expiry.
            self._token_expires = time.monotonic() + (TOKEN_MINUTES - 60) * 60
            self.logger.info("Signed in to The Trade Desk with the API login (token valid %s minutes)", TOKEN_MINUTES)
            return token

    def _drop_token(self) -> None:
        with self._token_lock:
            if not self._api_token:
                self._token = None
                self._token_expires = 0.0

    # --- calls ---------------------------------------------------------------------------------

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        """One call, retried on 429/5xx/timeouts (Retry-After or backoff). Returns the JSON body."""
        key = _endpoint_key(method, path)
        last_status: int | None = None
        last_detail = ""
        reauthed = False
        for attempt in range(1, MAX_ATTEMPTS + 1):
            headers = {"TTD-Auth": self._auth_token(), "User-Agent": self.user_agent, "Content-Type": "application/json"}
            started = time.monotonic()
            try:
                response = self.session.request(method, f"{self.api_url}{path}", json=body, headers=headers, timeout=TIMEOUT_SECONDS)
            except requests.RequestException as exc:
                self.stats.add(key, None, time.monotonic() - started)
                last_status, last_detail = None, type(exc).__name__
                self.stats.retry(key, last_detail)
                wait = min(60.0, 2.0**attempt)
                self.logger.warning("TTD %s: %s (attempt %s of %s); retrying in %.0fs", key, last_detail, attempt, MAX_ATTEMPTS, wait)
                self._sleep(wait)
                continue
            elapsed = time.monotonic() - started
            self.stats.add(key, response.status_code, elapsed)
            if response.status_code == 401 and not reauthed and not self._api_token:  # noqa: PLR2004
                # The session token ended early: sign in again once.
                reauthed = True
                self._drop_token()
                continue
            if response.status_code == 401:  # noqa: PLR2004
                raise TTDAuthError(f"The Trade Desk refused the {'API token' if self._api_token else 'session'} (401) on {key}")
            if response.status_code in RETRY_STATUSES:
                last_status, last_detail = response.status_code, _message(response)
                self.stats.retry(key, str(response.status_code))
                wait = _retry_after(response) or min(60.0, 2.0**attempt)
                self.logger.warning(
                    "TTD %s: %s %s (attempt %s of %s); retrying in %.0fs",
                    key, response.status_code, last_detail, attempt, MAX_ATTEMPTS, wait,
                )
                self._sleep(wait)
                continue
            if response.status_code >= 400:  # noqa: PLR2004
                raise TTDRequestError(method, path, response.status_code, _message(response))
            if elapsed > 30:  # noqa: PLR2004
                self.logger.info("TTD %s took %.1fs", key, elapsed)
            return response.json() if response.content else None
        raise TTDRequestError(method, path, last_status, f"gave up after {MAX_ATTEMPTS} attempts ({last_detail})")

    def get(self, path: str) -> Any:
        return self.request("GET", path)

    def query(self, path: str, body: dict[str, Any]) -> Iterator[dict[str, Any]]:
        """Every item of a paged POST .../query (PageStartIndex/PageSize). Stops at
        TotalFilteredCount, or at a short page when TTD doesn't send a total (MyReports)."""
        start = 0
        while True:
            page = self.request("POST", path, {**body, "PageStartIndex": start, "PageSize": PAGE_SIZE}) or {}
            items = page.get("Result") or []
            yield from items
            start += len(items)
            total = page.get("TotalFilteredCount")
            if not items or (total is not None and start >= total) or (total is None and len(items) < PAGE_SIZE):
                return


def _retry_after(response: requests.Response) -> float | None:
    value = response.headers.get("Retry-After")
    try:
        return min(300.0, max(1.0, float(value))) if value else None
    except ValueError:
        return None


def _message(response: requests.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return (response.text or "")[:200]
    if isinstance(body, dict):
        return str(body.get("Message") or body)[:300]
    return str(body)[:300]
