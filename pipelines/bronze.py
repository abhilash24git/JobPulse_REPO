# Databricks Lakeflow Declarative Pipeline (DLT): Bronze layer.
#
# Reads raw job envelopes either straight from Kafka (Amazon MSK) or, when
# the workspace can't reach the cluster, from JSONL files in a Unity Catalog
# volume via Auto Loader. Both paths produce the same Bronze table.
#
# Pipeline configuration (set in resources/jobpulse.pipeline.yml):
#   jobpulse.source_mode              kafka | volume
#   jobpulse.landing_path             /Volumes/<catalog>/<schema>/landing/jobs
#   jobpulse.kafka.bootstrap_servers  b-1.<cluster>.kafka.<region>.amazonaws.com:9196,...
#   jobpulse.kafka.topic              jobs.raw
#   jobpulse.kafka.auth               scram | iam
#   jobpulse.kafka.secret_scope       (scram) scope holding msk_username / msk_password
#   jobpulse.kafka.service_credential (iam) Unity Catalog service credential for an IAM role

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


def _msk_auth_options() -> dict[str, str]:
    """Kafka client options for Amazon MSK.

    scram: SASL/SCRAM-SHA-512 with a username/password stored in a secret scope
           (the same user you associated with the cluster in AWS Secrets Manager).
    iam:   IAM access control through a Unity Catalog service credential, so no
           secrets live in Databricks. Needs a runtime that supports the
           databricks.serviceCredential Kafka option.
    """
    auth = spark.conf.get("jobpulse.kafka.auth", "scram")  # noqa: F821
    if auth == "iam":
        return {
            "databricks.serviceCredential": spark.conf.get("jobpulse.kafka.service_credential"),  # noqa: F821
        }

    from pyspark.dbutils import DBUtils

    dbutils = DBUtils(spark)  # noqa: F821
    scope = spark.conf.get("jobpulse.kafka.secret_scope", "jobpulse")  # noqa: F821
    username = dbutils.secrets.get(scope, "msk_username")
    password = dbutils.secrets.get(scope, "msk_password")
    return {
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-512",
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required "
            f'username="{username}" password="{password}";'
        ),
    }


def _read_kafka() -> DataFrame:
    return (
        spark.readStream.format("kafka")  # noqa: F821
        .option("kafka.bootstrap.servers", spark.conf.get("jobpulse.kafka.bootstrap_servers"))  # noqa: F821
        .option("subscribe", spark.conf.get("jobpulse.kafka.topic", "jobs.raw"))  # noqa: F821
        .options(**_msk_auth_options())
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
@dlt.expect("known_source", "source IN ('greenhouse', 'lever')")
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
