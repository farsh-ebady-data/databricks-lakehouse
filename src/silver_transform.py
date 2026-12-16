"""Silver layer: cleanse, conform, dedupe. Bad rows go to quarantine."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def dedupe_latest(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """Keep the latest record per business key (CDC-style)."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def split_valid_quarantine(df: DataFrame, required_cols: list[str]):
    """Split into (valid, quarantine) on null required columns."""
    condition = F.lit(True)
    for c in required_cols:
        condition = condition & F.col(c).isNotNull()
    valid = df.filter(condition)
    quarantine = df.filter(~condition).withColumn(
        "_quarantine_reason", F.lit("null required column"))
    return valid, quarantine


def cleanse_customers(bronze: DataFrame) -> DataFrame:
    return (
        bronze.select(
            F.col("customer_id").cast("string").alias("customer_id"),
            F.trim(F.col("email")).alias("email"),
            F.upper(F.trim(F.col("country"))).alias("country"),
            F.to_timestamp("updated_at").alias("updated_at"),
        )
        .transform(lambda d: dedupe_latest(d, ["customer_id"], "updated_at"))
    )
