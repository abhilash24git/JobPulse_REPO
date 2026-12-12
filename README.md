# JobPulse — a real-time AI job market tool

A streaming lakehouse that collects public job postings, uses LLMs to pull out skills and
salaries, and lets you ask questions about the job market or match your resume.

**Stack:** Kafka (Redpanda locally, Amazon MSK on AWS) · Databricks Lakeflow
Declarative Pipelines · Delta Lake · Unity Catalog · Auto Loader · Databricks Asset Bundles ·
*(coming)* Foundation Model APIs · Mosaic AI Vector Search · MLflow · Databricks Apps

## Architecture

```
Greenhouse / Lever public job boards
        │  Python producer: polls every 15 min, sends only new or changed jobs
        ▼
Kafka topic jobs.raw  (key = source:company:job_id, compacted)  + jobs.dlq
        │                                 │
        │ (Amazon MSK)                    │ (or JSONL files → UC volume)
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
- **Two ways into Bronze.** Direct Kafka streaming (Amazon MSK) or JSONL files in a Unity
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

**Path B, Kafka on Amazon MSK:**

> ⚠️ MSK is **not free**. A small provisioned cluster (2 × `kafka.t3.small`) costs roughly
> a few dollars a day plus storage and data transfer; check current AWS pricing. Create it
> when you need it and **delete it when you're done**.

1. **Cluster configuration.** In the MSK console, create a custom configuration with:
   ```
   allow.everyone.if.no.acl.found=false
   auto.create.topics.enable=true
   num.partitions=6
   ```
   (`allow.everyone...=false` is required for public access; auto-create keeps setup simple
   for a dev cluster.)
2. **Create the cluster.** Provisioned, Kafka 3.x, 2 brokers `kafka.t3.small`, in **public
   subnets**, with that configuration. Under security turn on **IAM role-based** and
   **SASL/SCRAM** authentication, TLS encryption, and turn off unauthenticated access.
   Creation takes about 15–30 minutes.
3. **Turn on public access.** Cluster → Properties → Networking → *Edit public access* →
   *SSL / IAM / SCRAM*. Then allow your IP (and Databricks' outbound IPs, if you know them)
   on ports **9196** (SCRAM) and **9198** (IAM) in the cluster's security group.
4. **Producer → MSK with IAM.** Give your AWS user/role a policy like this, then set the
   IAM block in `.env` (see `.env.example`) and run `make produce`:
   ```json
   {"Version": "2012-10-17", "Statement": [{"Effect": "Allow",
     "Action": ["kafka-cluster:Connect", "kafka-cluster:WriteDataIdempotently",
                "kafka-cluster:DescribeTopic", "kafka-cluster:CreateTopic",
                "kafka-cluster:WriteData", "kafka-cluster:ReadData",
                "kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"],
     "Resource": ["arn:aws:kafka:<region>:<account>:cluster/<cluster-name>/*",
                  "arn:aws:kafka:<region>:<account>:topic/<cluster-name>/*",
                  "arn:aws:kafka:<region>:<account>:group/<cluster-name>/*"]}]}
   ```
5. **Databricks → MSK.** Choose one:
   - **SCRAM** (works on any workspace, including Free Edition if it can reach the public
     endpoint): create a Secrets Manager secret whose name starts with `AmazonMSK_`,
     encrypted with a customer-managed KMS key, holding `{"username": ..., "password": ...}`,
     and associate it with the cluster. Because `allow.everyone.if.no.acl.found=false`, add
     Kafka ACLs giving that user `Read`/`Describe` on `jobs.raw` and its consumer groups (run
     `kafka-acls.sh` from a client that can reach the cluster). Then:
     ```bash
     databricks secrets create-scope jobpulse
     databricks secrets put-secret jobpulse msk_username
     databricks secrets put-secret jobpulse msk_password
     databricks bundle deploy --var="source_mode=kafka" --var="kafka_bootstrap_servers=<public SCRAM brokers :9196>"
     ```
   - **IAM** (workspace in your own AWS account): create a Unity Catalog *service
     credential* for an IAM role with `kafka-cluster:Connect`, `DescribeTopic`, `ReadData`,
     `DescribeGroup`, `AlterGroup`, then:
     ```bash
     databricks bundle deploy --var="source_mode=kafka" --var="kafka_auth=iam" \
       --var="kafka_service_credential=<credential name>" --var="kafka_bootstrap_servers=<public IAM brokers :9198>"
     ```
6. `make run`, then check Bronze as below.

If the Databricks workspace can't reach MSK (Free Edition's network access is limited), keep
MSK for the producer and use Path A for Databricks. That is a real-world trade-off worth
describing in the README and in interviews.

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

Only public job board endpoints are used (Greenhouse Job Board API, Lever Postings API),
polled at most every 15 minutes, a few companies at a time. Postings belong to their
companies; this project is for learning and analysis.
