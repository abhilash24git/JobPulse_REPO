"""Settings, read from environment variables (and a .env file if present)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from importlib import resources
from pathlib import Path

import yaml
from dotenv import load_dotenv


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    security_protocol: str
    sasl_username: str | None
    sasl_password: str | None
    topic: str
    dlq_topic: str

    @classmethod
    def from_env(cls) -> KafkaSettings:
        load_dotenv()
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
            sasl_username=os.getenv("KAFKA_SASL_USERNAME") or None,
            sasl_password=os.getenv("KAFKA_SASL_PASSWORD") or None,
            topic=os.getenv("KAFKA_TOPIC", "jobs.raw"),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "jobs.dlq"),
        )

    def producer_config(self) -> dict[str, object]:
        conf: dict[str, object] = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": "jobpulse-producer",
            # Idempotent producer: no duplicates from retries, ordering kept per partition.
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "zstd",
            "linger.ms": 50,
            # Job descriptions can be large HTML; allow up to 8 MB per record.
            "message.max.bytes": 8 * 1024 * 1024,
        }
        if self.security_protocol.upper() == "SASL_SSL":
            if not (self.sasl_username and self.sasl_password):
                raise ValueError("SASL_SSL needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")
            conf.update(
                {
                    "security.protocol": "SASL_SSL",
                    "sasl.mechanisms": "PLAIN",
                    "sasl.username": self.sasl_username,
                    "sasl.password": self.sasl_password,
                }
            )
        return conf


def load_sources(path: Path | None = None) -> dict[str, list[str]]:
    """Return {source_name: [company, ...]} from sources.yml."""
    if path is None:
        text = resources.files(__package__).joinpath("sources.yml").read_text()
    else:
        text = Path(path).read_text()
    data = yaml.safe_load(text) or {}
    return {str(k): [str(c) for c in (v or [])] for k, v in data.items()}
