"""Data-quality gates between medallion layers. Fail loudly, early."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataQualityError(Exception):
    pass


def check_no_null_keys(df: DataFrame, keys: list[str]) -> None:
    for k in keys:
        n = df.filter(F.col(k).isNull()).count()
        if n:
            raise DataQualityError(f"{n} rows with null key: {k}")


def check_unique(df: DataFrame, keys: list[str]) -> None:
    dupes = df.groupBy(*keys).count().filter("count > 1").count()
    if dupes:
        raise DataQualityError(f"{dupes} duplicate key groups on {keys}")


def check_row_count_reconciles(source: DataFrame, target: DataFrame,
                               tolerance_pct: float = 0.0) -> None:
    s, t = source.count(), target.count()
    if s and abs(s - t) / s * 100 > tolerance_pct:
        raise DataQualityError(f"row count mismatch: source={s} target={t}")
