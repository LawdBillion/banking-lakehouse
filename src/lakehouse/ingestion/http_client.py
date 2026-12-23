"""HTTP ingestion primitives: retries with exponential backoff + jitter, and pagination.

Retry policy (what is and is not retried):
  * retried:     timeouts, connection errors, HTTP 408/425/429/500/502/503/504
  * not retried: other 4xx (401/403/404/422...) - retrying a bad request or bad credentials
                 only hides the bug, so they fail fast with NonRetryableHTTPError
  * Retry-After (seconds) from the server is honoured, capped at 60s
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field

import httpx

log = logging.getLogger(__name__)
RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})
MAX_RETRY_AFTER = 60.0


class RetriesExhausted(Exception):
    """All attempts failed with retryable errors."""


class NonRetryableHTTPError(Exception):
    def __init__(self, status: int, url: str, body: str):
        super().__init__(f"HTTP {status} from {url}: {body[:200]}")
        self.status = status


class InvalidResponse(Exception):
    """The server answered 2xx but the body was not what the contract promises."""


@dataclass
class RetryPolicy:
    max_attempts: int = 5
    base_delay: float = 0.5
    max_delay: float = 20.0
    jitter: float = 0.25
    sleep: Callable[[float], None] = field(default=time.sleep, repr=False)

    def delay_for(self, attempt: int, retry_after: float | None = None) -> float:
        if retry_after is not None:
            return min(retry_after, MAX_RETRY_AFTER)
        backoff = min(self.max_delay, self.base_delay * (2 ** (attempt - 1)))
        return max(0.0, backoff * (1 + random.uniform(-self.jitter, self.jitter)))


@dataclass
class CallStats:
    requests: int = 0
    retries: int = 0


def _parse_retry_after(value: str | None) -> float | None:
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None  # HTTP-date form is not supported; fall back to backoff


def request_with_retry(client: httpx.Client, method: str, url: str, *, params: dict | None = None,
                       headers: dict | None = None, policy: RetryPolicy | None = None,
                       stats: CallStats | None = None) -> httpx.Response:
    policy = policy or RetryPolicy()
    attempt = 0
    while True:
        attempt += 1
        retry_after: float | None = None
        if stats:
            stats.requests += 1
        try:
            resp = client.request(method, url, params=params, headers=headers)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            reason = f"{type(exc).__name__}: {exc}"
        else:
            if resp.status_code < 400:
                return resp
            if resp.status_code not in RETRYABLE_STATUS:
                raise NonRetryableHTTPError(resp.status_code, str(resp.request.url), resp.text)
            reason = f"HTTP {resp.status_code}"
            retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
        if attempt >= policy.max_attempts:
            raise RetriesExhausted(f"{method} {url} failed after {attempt} attempts (last: {reason})")
        delay = policy.delay_for(attempt, retry_after)
        if stats:
            stats.retries += 1
        log.warning("%s %s -> %s; retry %d/%d in %.1fs", method, url, reason, attempt, policy.max_attempts - 1, delay)
        policy.sleep(delay)


def paginate(client: httpx.Client, path: str, *, params: dict | None = None, page_size: int = 500,
             headers: dict | None = None, policy: RetryPolicy | None = None,
             stats: CallStats | None = None) -> Iterator[list[dict]]:
    """Yield one list of records per page, following `next_page` until it is null.

    Each page request is retried independently, so a transient failure on page 7 does not
    restart the whole extract. (Page/offset pagination can skip or repeat rows if the source
    is written to mid-extract; the downstream merge is idempotent, which absorbs repeats, and
    the inclusive `updated_since` watermark re-fetches anything that was missed next run.)
    """
    page = 1
    while page:
        resp = request_with_retry(client, "GET", path, params={**(params or {}), "page": page, "page_size": page_size},
                                  headers=headers, policy=policy, stats=stats)
        try:
            body = resp.json()
            data, nxt = body["data"], body.get("next_page")
        except (ValueError, KeyError, TypeError) as exc:
            raise InvalidResponse(f"{path} page {page}: unexpected response shape ({exc})") from exc
        yield data
        if nxt is not None and nxt <= page:
            raise InvalidResponse(f"{path}: next_page={nxt} does not advance past page {page}")
        page = nxt
