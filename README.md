# JobPulse — a real-time AI job market tool

A streaming lakehouse that collects public job postings, uses LLMs to pull out skills and
salaries, and lets you ask questions about the job market or match your resume.

**Stack:** Kafka (Redpanda locally, Confluent Cloud in the cloud) · Databricks Lakeflow
Declarative Pipelines · Delta Lake · Unity Catalog · Auto Loader · Databricks Asset Bundles ·
*(coming)* Foundation Model APIs · Mosaic AI Vector Search · MLflow · Databricks Apps

## Architecture

```
Greenhouse / Lever / Ashby public job boards
        │  Python producer: polls every 15 min, sends only new or changed jobs
        ▼
Kafka topic jobs.raw  (key = source:company:job_id, compacted)  + jobs.dlq
        │                                 │
        │ (Confluent Cloud)               │ (or JSONL files → UC volume)
        ▼                                 ▼
Databricks Lakeflow pipeline ── bronze_jobs (raw, append-only, expectations)
        ▼
   silver_jobs (week 2) → gold marts (week 2) → LLM enrichment + RAG (week 3) → app (week 4)
```

## Status

| Week | Scope | Status |
|---|---|---|
| 1 | Producers, Kafka, Bronze | ✅ built |
| 2 | Silver (CDC, dedup, quality), Gold marts, Workflows, CI | ⏳ |
| 3 | LLM enrichment, Vector Search, RAG, resume matcher, MLflow eval | ⏳ |
| 4 | Databricks App, AI/BI dashboard, Genie, demo | ⏳ |

## Design decisions

- **Raw payload in Bronze.** The producer wraps each posting in an envelope (source, company,
  id, fetch time, content hash) and leaves the source JSON untouched, so Silver can re-parse
  history whenever the parsing logic changes, without fetching anything again.
- **Change detection in the producer.** A content hash per job means a poll sends only new or
  changed postings. The state is updated only after Kafka confirms delivery, so a failed
  send is retried on the next poll (at-least-once; Silver deduplicates).
- **Key = `source:company:job_id`.** All versions of one job go to the same partition in
  order, and the compacted topic keeps the latest version of each job.
- **Idempotent producer** (`enable.idempotence`, `acks=all`): broker retries cause no
  duplicates.
- **Dead-letter queue.** Boards that fail, records without an id, and oversized messages go
  to `jobs.dlq` instead of stopping the run.
- **Two ways into Bronze.** Direct Kafka streaming (Confluent Cloud) or JSONL files in a Unity
  Catalog volume read with Auto Loader. The volume path works on Databricks Free Edition when
  the workspace can't reach an outside broker. Both give the same Bronze table.

## Run it locally

Needs [uv](https://docs.astral.sh/uv/) and Docker.

```bash
make install            # Python 3.11+ env with dependencies
make test               # unit tests
make kafka-up           # Redpanda broker + console at http://localhost:8080
cp .env.example .env
make produce            # one poll into the local jobs.raw topic
```

Open http://localhost:8080, go to Topics → `jobs.raw`, and look at the messages.

Run the producer continuously in Docker:

```bash
docker compose --profile producer up --build producer
```

Edit `producers/jobpulse_producer/sources.yml` to change which companies are tracked.

## Run it on Databricks

Uses the Databricks CLI and a workspace (Free Edition works).

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle validate
make deploy             # creates schema, landing volume, pipeline and hourly job
```

**Path A, files (default):**

```bash
make produce-file                       # writes data/landing/jobs/*.jsonl
make upload SCHEMA=<deployed schema>    # copy to the landing volume
make run                                # run the pipeline
```

**Path B, Kafka (Confluent Cloud):**

1. Create a Basic cluster, topics `jobs.raw` and `jobs.dlq`, and an API key.
2. Point `.env` at the cluster (see `.env.example`) and run `make produce`.
3. Store the key in a secret scope:
   ```bash
   databricks secrets create-scope jobpulse
   databricks secrets put-secret jobpulse kafka_api_key
   databricks secrets put-secret jobpulse kafka_api_secret
   ```
4. Deploy with Kafka on:
   ```bash
   databricks bundle deploy --var="source_mode=kafka" --var="kafka_bootstrap_servers=<bootstrap>"
   make run
   ```

Check the result:

```sql
SELECT source, company, count(*) AS versions, count(DISTINCT source_job_id) AS jobs
FROM workspace.<schema>.bronze_jobs
GROUP BY ALL ORDER BY jobs DESC;
```

## Repo layout

```
producers/jobpulse_producer/   Kafka producer: fetchers, envelope, change tracking, sinks, CLI
pipelines/bronze.py            Lakeflow Bronze table (Kafka or Auto Loader)
resources/                     Asset Bundle: schema, volume, pipeline, scheduled job
databricks.yml                 Bundle config with dev and prod targets
docker-compose.yml             Redpanda + console + producer
tests/                         pytest unit tests
```

## Data sources

Only public job board endpoints are used (Greenhouse Job Board API, Lever Postings API, Ashby
Posting API),
polled at most every 15 minutes, a few companies at a time. Postings belong to their
companies; this project is for learning and analysis.
