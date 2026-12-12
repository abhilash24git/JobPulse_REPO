"""The record we put on Kafka: source metadata plus the untouched source payload.

Bronze keeps the raw payload so Silver can re-parse it any time the parsing
logic changes, without re-fetching from the job boards.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

SCHEMA_VERSION = 1


def content_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class JobEnvelope:
    source: str
    company: str
    source_job_id: str
    fetched_at: str
    content_hash: str
    payload: dict[str, Any]
    schema_version: int = SCHEMA_VERSION

    @classmethod
    def build(
        cls,
        source: str,
        company: str,
        source_job_id: str,
        payload: dict[str, Any],
        fetched_at: datetime | None = None,
    ) -> JobEnvelope:
        if not source_job_id:
            raise ValueError("source_job_id is empty")
        ts = (fetched_at or datetime.now(UTC)).isoformat(timespec="seconds")
        return cls(
            source=source,
            company=company,
            source_job_id=source_job_id,
            fetched_at=ts,
            content_hash=content_hash(payload),
            payload=payload,
        )

    @property
    def key(self) -> str:
        """Kafka key. One job always lands on the same partition, which keeps
        its versions in order and lets a compacted topic keep the latest one."""
        return f"{self.source}:{self.company}:{self.source_job_id}"

    def to_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False, separators=(",", ":"))
