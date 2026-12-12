"""CLI: poll the job boards and send new or changed postings to a sink.

jobpulse-produce --once                   # one poll to local Kafka
jobpulse-produce --sink file --once       # write JSONL to data/landing
jobpulse-produce --sink both              # Kafka + files, poll every 15 minutes
"""

from __future__ import annotations

import argparse
import logging
import signal
import time
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from .config import KafkaSettings, load_sources
from .envelope import JobEnvelope
from .sinks import FanOutSink, FileSink, KafkaSink, Sink, dlq_record
from .sources import iter_sources, make_client
from .state import SeenStore

log = logging.getLogger("jobpulse")


@dataclass
class RunStats:
    fetched: int = 0
    changed: int = 0
    delivered: int = 0
    failed_boards: list[str] = field(default_factory=list)


def run_once(
    sources: dict[str, list[str]],
    sink: Sink,
    store: SeenStore,
    client: httpx.Client,
    pause_seconds: float = 1.0,
) -> RunStats:
    stats = RunStats()
    pending: dict[str, str] = {}

    for source, company, fetcher in iter_sources(sources):
        try:
            raw_jobs = fetcher(client, company)
        except Exception as exc:  # one bad board must not stop the others
            log.error("Fetching %s/%s failed: %s", source, company, exc)
            stats.failed_boards.append(f"{source}/{company}")
            sink.send_dlq(dlq_record(f"fetch_failed: {type(exc).__name__}", source, company, exc))
            continue

        board_changed = 0
        for job_id, payload in raw_jobs:
            stats.fetched += 1
            try:
                env = JobEnvelope.build(source, company, job_id, payload)
            except ValueError as exc:
                sink.send_dlq(dlq_record(f"invalid_job: {exc}", source, company, payload))
                continue
            if store.is_changed(env.key, env.content_hash):
                sink.send(env)
                pending[env.key] = env.content_hash
                board_changed += 1
        log.info("%s/%s: %d jobs, %d new or changed", source, company, len(raw_jobs), board_changed)
        time.sleep(pause_seconds)

    delivered = sink.flush()
    for key in delivered:
        if key in pending:
            store.mark(key, pending[key])
    store.save()

    stats.changed = len(pending)
    stats.delivered = len(delivered & pending.keys())
    return stats


def build_sink(kind: str, out_dir: Path) -> Sink:
    sinks: list[Sink] = []
    if kind in ("kafka", "both"):
        kafka = KafkaSettings.from_env()
        sinks.append(KafkaSink(kafka.producer_config(), kafka.topic, kafka.dlq_topic))
    if kind in ("file", "both"):
        sinks.append(FileSink(out_dir))
    return sinks[0] if len(sinks) == 1 else FanOutSink(sinks)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--sink", choices=["kafka", "file", "both"], default="kafka")
    parser.add_argument("--sources", type=Path, help="sources.yml (default: the packaged one)")
    parser.add_argument("--out-dir", type=Path, default=Path("data/landing"))
    parser.add_argument("--state-file", type=Path, default=Path(".state/seen.json"))
    parser.add_argument("--once", action="store_true", help="poll once and exit")
    parser.add_argument("--interval-seconds", type=int, default=900)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if args.interval_seconds < 300 and not args.once:
        parser.error("--interval-seconds must be at least 300: be polite to the job boards")

    sources = load_sources(args.sources)
    store = SeenStore(args.state_file)
    stopping = False

    def _stop(*_):  # noqa: ANN002
        nonlocal stopping
        stopping = True
        log.info("Stopping after this poll")

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    with make_client() as client:
        while True:
            sink = build_sink(args.sink, args.out_dir)  # new FileSink = new file per poll
            stats = run_once(sources, sink, store, client)
            log.info(
                "Poll done: fetched=%d changed=%d delivered=%d failed_boards=%s tracked=%d",
                stats.fetched,
                stats.changed,
                stats.delivered,
                stats.failed_boards,
                len(store),
            )
            if args.once or stopping:
                break
            for _ in range(args.interval_seconds):
                if stopping:
                    break
                time.sleep(1)
            if stopping:
                break


if __name__ == "__main__":
    main()
