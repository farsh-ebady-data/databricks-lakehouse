import pytest
from pyspark.sql import SparkSession

from src.silver_transform import cleanse_customers, dedupe_latest


@pytest.fixture(scope="session")
def spark():
    return (SparkSession.builder.master("local[2]")
            .appName("tests").getOrCreate())


def test_dedupe_keeps_latest(spark):
    df = spark.createDataFrame(
        [(1, "2026-01-01", "a"), (1, "2026-01-02", "b")],
        ["id", "updated_at", "val"])
    out = dedupe_latest(df, ["id"], "updated_at").collect()
    assert len(out) == 1 and out[0]["val"] == "b"


def test_cleanse_customers_normalizes(spark):
    df = spark.createDataFrame(
        [(" c1 ", " a@b.com ", "us", "2026-01-01 00:00:00")],
        ["customer_id", "email", "country", "updated_at"])
    row = cleanse_customers(df).collect()[0]
    assert row["email"] == "a@b.com" and row["country"] == "US"
