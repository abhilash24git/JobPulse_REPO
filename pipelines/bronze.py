# Databricks Lakeflow Declarative Pipeline (DLT): Bronze layer.
#
# Reads raw job envelopes either straight from Kafka (Confluent Cloud) or, when
# the workspace can't reach a broker, from JSONL files in a Unity Catalog volume
# via Auto Loader. Both paths produce the same Bronze table.
#
# Pipeline configuration (set in resources/jobpulse.pipeline.yml):
#   jobpulse.source_mode              kafka | volume
#   jobpulse.landing_path             /Volumes/<catalog>/<schema>/landing/jobs
#   jobpulse.kafka.bootstrap_servers  pkc-....confluent.cloud:9092
#   jobpulse.kafka.topic              jobs.raw
#   jobpulse.kafka.secret_scope       scope holding kafka_api_key / kafka_api_secret

import dlt
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

ENVELOPE_SCHEMA = StructType(
    [
        StructField("source", StringType()),
        StructField("company", StringType()),
        StructField("source_job_id", StringType()),
        StructField("fetched_at", StringType()),
        StructField("content_hash", StringType()),
        StructField("schema_version", IntegerType()),
    ]
)

SOURCE_MODE = spark.conf.get("jobpulse.source_mode", "volume")  # noqa: F821 (spark is injected)


def _read_kafka() -> DataFrame:
    from pyspark.dbutils import DBUtils

    dbutils = DBUtils(spark)  # noqa: F821
    scope = spark.conf.get("jobpulse.kafka.secret_scope", "jobpulse")  # noqa: F821
    api_key = dbutils.secrets.get(scope, "kafka_api_key")
    api_secret = dbutils.secrets.get(scope, "kafka_api_secret")
    jaas = (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{api_key}" password="{api_secret}";'
    )
    return (
        spark.readStream.format("kafka")  # noqa: F821
        .option("kafka.bootstrap.servers", spark.conf.get("jobpulse.kafka.bootstrap_servers"))  # noqa: F821
        .option("subscribe", spark.conf.get("jobpulse.kafka.topic", "jobs.raw"))  # noqa: F821
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", jaas)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 50000)
        .load()
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_value"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.lit(None).cast("string").alias("source_file"),
        )
    )


def _read_volume() -> DataFrame:
    path = spark.conf.get("jobpulse.landing_path")  # noqa: F821
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "text")  # one envelope JSON per line
        .option("pathGlobFilter", "*.jsonl")
        .load(path)
        .select(
            F.lit(None).cast("string").alias("kafka_key"),
            F.col("value").alias("raw_value"),
            F.lit(None).cast("string").alias("kafka_topic"),
            F.lit(None).cast("int").alias("kafka_partition"),
            F.lit(None).cast("long").alias("kafka_offset"),
            F.lit(None).cast("timestamp").alias("kafka_timestamp"),
            F.col("_metadata.file_path").alias("source_file"),
        )
    )


@dlt.table(
    name="bronze_jobs",
    comment="Raw job postings, one row per received version. Payload kept as JSON text.",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
    cluster_by=["source", "company"],
)
@dlt.expect("parsable_envelope", "source_job_id IS NOT NULL")
@dlt.expect("known_source", "source IN ('greenhouse', 'lever', 'ashby')")
@dlt.expect("has_payload", "payload IS NOT NULL")
def bronze_jobs() -> DataFrame:
    raw = _read_kafka() if SOURCE_MODE == "kafka" else _read_volume()
    env = F.from_json("raw_value", ENVELOPE_SCHEMA)
    return raw.select(
        env.source.alias("source"),
        env.company.alias("company"),
        env.source_job_id.alias("source_job_id"),
        F.to_timestamp(env.fetched_at).alias("fetched_at"),
        env.content_hash.alias("content_hash"),
        env.schema_version.alias("schema_version"),
        F.get_json_object("raw_value", "$.payload").alias("payload"),
        "raw_value",
        "kafka_key",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "source_file",
        F.current_timestamp().alias("ingested_at"),
    )
