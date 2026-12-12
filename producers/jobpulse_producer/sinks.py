"""Where envelopes go: Kafka, JSONL files (for a Unity Catalog volume), or both."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from .envelope import JobEnvelope

log = logging.getLogger(__name__)


def dlq_record(error: str, source: str, company: str, detail: Any = None) -> dict[str, Any]:
    return {
        "error": error,
        "source": source,
        "company": company,
        "detail": str(detail)[:2000] if detail is not None else None,
        "failed_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }


class Sink(Protocol):
    def send(self, env: JobEnvelope) -> None: ...
    def send_dlq(self, record: dict[str, Any]) -> None: ...
    def flush(self) -> set[str]:
        """Block until sent; return the keys that were delivered."""
        ...


class KafkaSink:
    def __init__(self, producer_config: dict[str, object], topic: str, dlq_topic: str):
        from confluent_kafka import Producer  # imported lazily so file-only runs need no broker

        self._producer = Producer(producer_config)
        self.topic = topic
        self.dlq_topic = dlq_topic
        self._delivered: set[str] = set()
        self.failed = 0

    def _on_delivery(self, err, msg) -> None:  # noqa: ANN001 (confluent callback types)
        key = msg.key().decode() if msg.key() else ""
        if err is not None:
            self.failed += 1
            log.error("Delivery failed for %s: %s", key, err)
        elif msg.topic() == self.topic:
            self._delivered.add(key)

    def send(self, env: JobEnvelope) -> None:
        from confluent_kafka import KafkaException

        try:
            self._producer.produce(
                self.topic,
                key=env.key.encode(),
                value=env.to_json().encode(),
                headers={"schema_version": str(env.schema_version), "source": env.source},
                on_delivery=self._on_delivery,
            )
        except BufferError:
            # Local queue full: let it drain, then retry once.
            self._producer.poll(1.0)
            self.send(env)
            return
        except KafkaException as exc:  # e.g. MSG_SIZE_TOO_LARGE
            self.send_dlq(dlq_record(f"produce_failed: {exc}", env.source, env.company, env.key))
        self._producer.poll(0)

    def send_dlq(self, record: dict[str, Any]) -> None:
        self._producer.produce(self.dlq_topic, value=json.dumps(record).encode())
        self._producer.poll(0)

    def flush(self) -> set[str]:
        remaining = self._producer.flush(60)
        if remaining:
            log.error("%d messages still undelivered after flush timeout", remaining)
        delivered, self._delivered = self._delivered, set()
        return delivered


class FileSink:
    """Writes one JSONL file per run. Upload the folder to a UC volume and the
    Bronze pipeline picks it up with Auto Loader."""

    def __init__(self, out_dir: Path):
        self.out_dir = Path(out_dir)
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        self._jobs_path = self.out_dir / "jobs" / f"jobs_{stamp}.jsonl"
        self._dlq_path = self.out_dir / "dlq" / f"dlq_{stamp}.jsonl"
        self._buffer: list[JobEnvelope] = []
        self._dlq: list[dict[str, Any]] = []

    def send(self, env: JobEnvelope) -> None:
        self._buffer.append(env)

    def send_dlq(self, record: dict[str, Any]) -> None:
        self._dlq.append(record)

    def flush(self) -> set[str]:
        if self._buffer:
            self._jobs_path.parent.mkdir(parents=True, exist_ok=True)
            with self._jobs_path.open("a", encoding="utf-8") as fh:
                for env in self._buffer:
                    fh.write(env.to_json() + "\n")
            log.info("Wrote %d jobs to %s", len(self._buffer), self._jobs_path)
        if self._dlq:
            self._dlq_path.parent.mkdir(parents=True, exist_ok=True)
            with self._dlq_path.open("a", encoding="utf-8") as fh:
                for rec in self._dlq:
                    fh.write(json.dumps(rec) + "\n")
        delivered = {env.key for env in self._buffer}
        self._buffer, self._dlq = [], []
        return delivered


class FanOutSink:
    """Send to several sinks; a key counts as delivered only if every sink delivered it."""

    def __init__(self, sinks: list[Sink]):
        self.sinks = sinks

    def send(self, env: JobEnvelope) -> None:
        for s in self.sinks:
            s.send(env)

    def send_dlq(self, record: dict[str, Any]) -> None:
        for s in self.sinks:
            s.send_dlq(record)

    def flush(self) -> set[str]:
        results = [s.flush() for s in self.sinks]
        return set.intersection(*results) if results else set()
