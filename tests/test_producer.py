import json
from datetime import UTC, datetime

import httpx
import pytest
from jobpulse_producer.config import KafkaSettings, load_sources
from jobpulse_producer.envelope import JobEnvelope, content_hash
from jobpulse_producer.main import run_once
from jobpulse_producer.sinks import FanOutSink, FileSink
from jobpulse_producer.sources import fetch_greenhouse, fetch_lever
from jobpulse_producer.state import SeenStore

GREENHOUSE = {"jobs": [{"id": 1, "title": "Data Engineer"}, {"id": 2, "title": "ML Engineer"}]}
LEVER = [{"id": "abc", "text": "Analytics Engineer"}, {"text": "missing id"}]


def mock_client(routes: dict[str, httpx.Response]) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        for prefix, resp in routes.items():
            if str(request.url).startswith(prefix):
                return resp
        return httpx.Response(404, json={"ok": False})

    return httpx.Client(transport=httpx.MockTransport(handler))


class RecordingSink:
    def __init__(self, drop: set[str] | None = None):
        self.sent: list[JobEnvelope] = []
        self.dlq: list[dict] = []
        self.drop = drop or set()

    def send(self, env):
        self.sent.append(env)

    def send_dlq(self, record):
        self.dlq.append(record)

    def flush(self):
        return {e.key for e in self.sent} - self.drop


@pytest.fixture
def client():
    return mock_client(
        {
            "https://boards-api.greenhouse.io/v1/boards/acme/jobs": httpx.Response(
                200, json=GREENHOUSE
            ),
            "https://api.lever.co/v0/postings/globex": httpx.Response(200, json=LEVER),
        }
    )


def test_content_hash_ignores_key_order():
    assert content_hash({"a": 1, "b": 2}) == content_hash({"b": 2, "a": 1})
    assert content_hash({"a": 1}) != content_hash({"a": 2})


def test_envelope_key_and_json():
    env = JobEnvelope.build("greenhouse", "acme", "1", {"id": 1}, datetime(2026, 1, 1, tzinfo=UTC))
    assert env.key == "greenhouse:acme:1"
    data = json.loads(env.to_json())
    assert data["fetched_at"] == "2026-01-01T00:00:00+00:00"
    assert data["payload"] == {"id": 1}
    assert data["schema_version"] == 1


def test_envelope_rejects_empty_id():
    with pytest.raises(ValueError):
        JobEnvelope.build("lever", "x", "", {})


def test_fetchers_parse_ids(client):
    assert [i for i, _ in fetch_greenhouse(client, "acme")] == ["1", "2"]
    assert [i for i, _ in fetch_lever(client, "globex")] == ["abc"]  # record without id skipped


def test_run_once_sends_only_changes(tmp_path, client):
    sources = {"greenhouse": ["acme"], "lever": ["globex"]}
    store = SeenStore(tmp_path / "seen.json")

    first = RecordingSink()
    stats = run_once(sources, first, store, client, pause_seconds=0)
    assert stats.fetched == 3 and stats.changed == 3 and stats.delivered == 3

    # Same data again: nothing new. State survives a reload from disk.
    second = RecordingSink()
    stats = run_once(sources, second, SeenStore(tmp_path / "seen.json"), client, pause_seconds=0)
    assert stats.changed == 0 and second.sent == []


def test_undelivered_jobs_are_retried_next_poll(tmp_path, client):
    sources = {"greenhouse": ["acme"]}
    store = SeenStore(tmp_path / "seen.json")
    run_once(sources, RecordingSink(drop={"greenhouse:acme:2"}), store, client, pause_seconds=0)

    retry = RecordingSink()
    run_once(sources, retry, store, client, pause_seconds=0)
    assert [e.key for e in retry.sent] == ["greenhouse:acme:2"]


def test_failed_board_goes_to_dlq(tmp_path, client):
    sink = RecordingSink()
    stats = run_once({"greenhouse": ["nope"]}, sink, SeenStore(tmp_path / "s.json"), client, 0)
    assert stats.failed_boards == ["greenhouse/nope"]
    assert sink.dlq[0]["error"].startswith("fetch_failed")


def test_file_sink_writes_jsonl(tmp_path):
    sink = FileSink(tmp_path)
    env = JobEnvelope.build("lever", "globex", "abc", {"id": "abc"})
    sink.send(env)
    assert sink.flush() == {env.key}
    files = list((tmp_path / "jobs").glob("*.jsonl"))
    assert len(files) == 1
    assert json.loads(files[0].read_text().strip())["source_job_id"] == "abc"


def test_fanout_counts_key_only_if_all_sinks_delivered():
    env = JobEnvelope.build("lever", "globex", "abc", {"id": "abc"})
    fan = FanOutSink([RecordingSink(), RecordingSink(drop={env.key})])
    fan.send(env)
    assert fan.flush() == set()


def test_local_plaintext_config_has_no_sasl():
    conf = KafkaSettings("localhost:19092", "PLAINTEXT", "t", "d").producer_config()
    assert "security.protocol" not in conf and conf["enable.idempotence"] is True


def test_msk_scram_config_requires_credentials():
    with pytest.raises(ValueError):
        KafkaSettings("b-1:9196", "SASL_SSL", "t", "d").producer_config()
    conf = KafkaSettings(
        "b-1:9196", "SASL_SSL", "t", "d", sasl_username="u", sasl_password="p"
    ).producer_config()
    assert conf["security.protocol"] == "SASL_SSL"
    assert conf["sasl.mechanisms"] == "SCRAM-SHA-512"
    assert conf["message.max.bytes"] == 1_000_000  # MSK broker default


def test_msk_iam_config_uses_oauthbearer_signer(monkeypatch):
    with pytest.raises(ValueError):  # region required
        KafkaSettings(
            "b-1:9198", "SASL_SSL", "t", "d", sasl_mechanism="AWS_MSK_IAM"
        ).producer_config()

    conf = KafkaSettings(
        "b-1:9198", "SASL_SSL", "t", "d", sasl_mechanism="AWS_MSK_IAM", aws_region="us-east-1"
    ).producer_config()
    assert conf["sasl.mechanisms"] == "OAUTHBEARER" and "sasl.username" not in conf

    from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

    monkeypatch.setattr(
        MSKAuthTokenProvider, "generate_auth_token", lambda region: (f"tok-{region}", 5000)
    )
    assert conf["oauth_cb"]("") == ("tok-us-east-1", 5.0)


def test_packaged_sources_load():
    sources = load_sources()
    assert "greenhouse" in sources and sources["greenhouse"]
