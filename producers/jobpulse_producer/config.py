"""Settings, read from environment variables (and a .env file if present)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from importlib import resources
from pathlib import Path

import yaml
from dotenv import load_dotenv

MSK_IAM = "AWS_MSK_IAM"


@dataclass(frozen=True)
class KafkaSettings:
    """Local Redpanda (PLAINTEXT) or Amazon MSK (SASL_SSL with SCRAM or IAM)."""

    bootstrap_servers: str
    security_protocol: str
    topic: str
    dlq_topic: str
    sasl_mechanism: str = "SCRAM-SHA-512"
    sasl_username: str | None = None
    sasl_password: str | None = None
    aws_region: str | None = None
    # MSK brokers accept ~1 MB records by default (message.max.bytes). Larger
    # records fail fast on the client and go to the DLQ instead of being rejected.
    max_message_bytes: int = 1_000_000

    @classmethod
    def from_env(cls) -> KafkaSettings:
        load_dotenv()
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
            topic=os.getenv("KAFKA_TOPIC", "jobs.raw"),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "jobs.dlq"),
            sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            sasl_username=os.getenv("KAFKA_SASL_USERNAME") or None,
            sasl_password=os.getenv("KAFKA_SASL_PASSWORD") or None,
            aws_region=os.getenv("AWS_REGION") or None,
            max_message_bytes=int(os.getenv("KAFKA_MAX_MESSAGE_BYTES", "1000000")),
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
            "message.max.bytes": self.max_message_bytes,
        }
        if self.security_protocol.upper() != "SASL_SSL":
            return conf

        conf["security.protocol"] = "SASL_SSL"
        mechanism = self.sasl_mechanism.upper()
        if mechanism == MSK_IAM:
            if not self.aws_region:
                raise ValueError("MSK IAM auth needs AWS_REGION")
            conf["sasl.mechanisms"] = "OAUTHBEARER"
            conf["oauth_cb"] = _msk_iam_token_callback(self.aws_region)
        else:  # SCRAM-SHA-512 (MSK) or SCRAM-SHA-256 / PLAIN
            if not (self.sasl_username and self.sasl_password):
                raise ValueError(f"{mechanism} needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")
            conf.update(
                {
                    "sasl.mechanisms": mechanism,
                    "sasl.username": self.sasl_username,
                    "sasl.password": self.sasl_password,
                }
            )
        return conf


def _msk_iam_token_callback(region: str):
    """librdkafka OAUTHBEARER callback that signs an MSK IAM token with the
    AWS credentials of the environment (profile, SSO, env vars or instance role)."""

    def callback(_oauth_config: str) -> tuple[str, float]:
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

        token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(region)
        return token, expiry_ms / 1000

    return callback


def load_sources(path: Path | None = None) -> dict[str, list[str]]:
    """Return {source_name: [company, ...]} from sources.yml."""
    if path is None:
        text = resources.files(__package__).joinpath("sources.yml").read_text()
    else:
        text = Path(path).read_text()
    data = yaml.safe_load(text) or {}
    return {str(k): [str(c) for c in (v or [])] for k, v in data.items()}
