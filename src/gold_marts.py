"""Gold layer: dimensional marts with Delta MERGE (CDC upsert)."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def merge_upsert(spark: SparkSession, updates: DataFrame, target_table: str,
                 keys: list[str]) -> None:
    """Idempotent upsert: rerunning the same batch changes nothing."""
    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (
        DeltaTable.forName(spark, target_table).alias("t")
        .merge(updates.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def build_fact_orders(silver_orders: DataFrame) -> DataFrame:
    return silver_orders.select(
        F.col("order_id"),
        F.col("customer_id"),
        F.to_date("order_ts").alias("order_date"),
        F.col("quantity").cast("int"),
        F.col("amount").cast("decimal(18,2)"),
        (F.col("quantity") * F.col("amount")).alias("line_total"),
    )
