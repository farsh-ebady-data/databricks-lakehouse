"""Bronze layer: incremental, append-only ingest into Delta Lake.

Pattern: land raw records exactly as received, add audit columns, never
transform. Bronze is the replayable source of truth.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def add_audit_columns(df: DataFrame, source_name: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(source_name))
        .withColumn("_ingest_date", F.current_date())
    )


def ingest_bronze(spark: SparkSession, source_path: str, table: str,
                  source_name: str, file_format: str = "json") -> int:
    """Read new files and append to the Bronze Delta table. Returns row count."""
    raw = spark.read.format(file_format).load(source_path)
    staged = add_audit_columns(raw, source_name)
    (
        staged.write.format("delta")
        .mode("append")
        .option("mergeSchema", "false")  # schema changes must be deliberate
        .saveAsTable(table)
    )
    return staged.count()
