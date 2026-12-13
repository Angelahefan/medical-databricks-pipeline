"""ClinicalTrials.gov API v2 client (stdlib only).

No pyspark, no third-party HTTP library: the same code runs in Databricks,
CI, and local unit tests. Network access goes through an injectable
``opener`` callable with the signature ``opener(url, timeout) -> bytes``
so tests can substitute a fake without monkeypatching urllib internals.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator

DEFAULT_BASE_URL = "https://clinicaltrials.gov/api/v2"
DEFAULT_USER_AGENT = "medical-databricks-pipeline/0.1 (Azure Databricks batch)"
MAX_PAGE_SIZE = 1000
RETRYABLE_STATUS = {429, 500, 502, 503, 504}

Opener = Callable[[str, float], bytes]


class ApiError(RuntimeError):
    """Raised when the API cannot be read after all retries."""


def _default_opener_factory(user_agent: str) -> Opener:
    def opener(url: str, timeout: float) -> bytes:
        request = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "User-Agent": user_agent},
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read()

    return opener


def build_studies_url(
    base_url: str = DEFAULT_BASE_URL,
    *,
    since_date: str | None = None,
    page_size: int = MAX_PAGE_SIZE,
    page_token: str | None = None,
) -> str:
    """Build a /studies URL, URL-encoding every parameter value.

    The incremental filter ``AREA[LastUpdatePostDate]RANGE[<since>,MAX]``
    contains brackets and a comma, so it must be percent-encoded as a whole;
    ``urllib.parse.urlencode`` does that.
    """
    if not 1 <= page_size <= MAX_PAGE_SIZE:
        raise ValueError(f"page_size must be 1..{MAX_PAGE_SIZE}, got {page_size}")
    params: dict[str, str] = {
        "format": "json",
        "pageSize": str(page_size),
        "countTotal": "true",
    }
    if since_date:
        params["filter.advanced"] = f"AREA[LastUpdatePostDate]RANGE[{since_date},MAX]"
    if page_token:
        params["pageToken"] = page_token
    return f"{base_url.rstrip('/')}/studies?{urllib.parse.urlencode(params)}"


class ClinicalTrialsClient:
    """Minimal API v2 client: version check + paginated study iteration."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        *,
        opener: Opener | None = None,
        max_retries: int = 4,
        timeout_seconds: float = 60.0,
        backoff_seconds: float = 2.0,
        user_agent: str = DEFAULT_USER_AGENT,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.opener = opener or _default_opener_factory(user_agent)
        self.max_retries = max_retries
        self.timeout_seconds = timeout_seconds
        self.backoff_seconds = backoff_seconds
        self.sleep = sleep

    def _get_json(self, url: str) -> dict:
        """GET JSON with bounded exponential backoff on 429/5xx/timeout."""
        last_error: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                payload = self.opener(url, self.timeout_seconds)
                return json.loads(payload.decode("utf-8"))
            except urllib.error.HTTPError as exc:
                last_error = exc
                if exc.code not in RETRYABLE_STATUS:
                    raise ApiError(f"GET {url} failed: HTTP {exc.code}") from exc
            except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                last_error = exc
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ApiError(f"GET {url} returned non-JSON payload") from exc
            if attempt < self.max_retries:
                self.sleep(self.backoff_seconds * (2**attempt))
        raise ApiError(
            f"GET {url} failed after {self.max_retries + 1} attempts: {last_error}"
        ) from last_error

    def get_version(self) -> dict:
        """Return the /version payload; ``dataTimestamp`` marks the refresh."""
        return self._get_json(f"{self.base_url}/version")

    def iter_study_pages(
        self,
        *,
        since_date: str | None = None,
        page_size: int = MAX_PAGE_SIZE,
    ) -> Iterator[tuple[list[dict], str | None, int | None, dict]]:
        """Yield ``(studies, page_token_used, total_count, raw_payload)``.

        Follows ``nextPageToken`` until the API stops returning one.
        ``page_token_used`` is the token that fetched this page (``None`` for
        the first page) so Bronze rows carry page provenance.
        ``raw_payload`` is the page JSON object exactly as received, so the
        caller can persist it verbatim as an ADLS landing file before
        loading Bronze (architecture ADR-008). A page that fails after
        retries raises :class:`ApiError`; callers must treat the whole run
        as failed and not advance the watermark.
        """
        page_token: str | None = None
        while True:
            url = build_studies_url(
                self.base_url,
                since_date=since_date,
                page_size=page_size,
                page_token=page_token,
            )
            payload = self._get_json(url)
            studies = payload.get("studies") or []
            total_count = payload.get("totalCount")
            yield studies, page_token, total_count, payload
            page_token = payload.get("nextPageToken")
            if not page_token:
                return
