"""Fetchers for public job board APIs. Each returns (source_job_id, payload) pairs."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable
from typing import Any

import httpx

log = logging.getLogger(__name__)

RawJob = tuple[str, dict[str, Any]]
Fetcher = Callable[[httpx.Client, str], list[RawJob]]

USER_AGENT = "jobpulse-portfolio-project/0.1 (+https://github.com)"


def _get_json(client: httpx.Client, url: str, params: dict[str, str], attempts: int = 3) -> Any:
    for attempt in range(1, attempts + 1):
        try:
            resp = client.get(url, params=params)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise httpx.HTTPStatusError(
                    f"retryable status {resp.status_code}", request=resp.request, response=resp
                )
            resp.raise_for_status()
            return resp.json()
        except (httpx.TransportError, httpx.HTTPStatusError) as exc:
            retryable = isinstance(exc, httpx.TransportError) or (
                exc.response.status_code == 429 or exc.response.status_code >= 500
            )
            if not retryable or attempt == attempts:
                raise
            wait = 2**attempt
            log.warning("GET %s failed (%s), retrying in %ss", url, exc, wait)
            time.sleep(wait)
    raise AssertionError("unreachable")


def fetch_greenhouse(client: httpx.Client, board: str) -> list[RawJob]:
    data = _get_json(
        client,
        f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs",
        params={"content": "true"},
    )
    return [(str(job["id"]), job) for job in data.get("jobs", []) if job.get("id") is not None]


def fetch_lever(client: httpx.Client, company: str) -> list[RawJob]:
    data = _get_json(
        client,
        f"https://api.lever.co/v0/postings/{company}",
        params={"mode": "json"},
    )
    if not isinstance(data, list):
        raise ValueError(f"unexpected Lever response for {company}: {str(data)[:200]}")
    return [(str(job["id"]), job) for job in data if job.get("id")]


def fetch_ashby(client: httpx.Client, company: str) -> list[RawJob]:
    data = _get_json(
        client,
        f"https://api.ashbyhq.com/posting-api/job-board/{company}",
        params={"includeCompensation": "true"},
    )
    if not isinstance(data, dict) or "jobs" not in data:
        raise ValueError(f"unexpected Ashby response for {company}: {str(data)[:200]}")
    # isListed=false marks jobs the company hid from its public board; skip them.
    return [
        (str(job["id"]), job) for job in data["jobs"] if job.get("id") and job.get("isListed", True)
    ]


FETCHERS: dict[str, Fetcher] = {
    "greenhouse": fetch_greenhouse,
    "lever": fetch_lever,
    "ashby": fetch_ashby,
}


def make_client(timeout: float = 30.0) -> httpx.Client:
    return httpx.Client(timeout=timeout, headers={"User-Agent": USER_AGENT}, follow_redirects=True)


def iter_sources(sources: dict[str, list[str]]) -> Iterable[tuple[str, str, Fetcher]]:
    for source, companies in sources.items():
        fetcher = FETCHERS.get(source)
        if fetcher is None:
            log.error("Unknown source %r in sources.yml, skipping", source)
            continue
        for company in companies:
            yield source, company, fetcher
