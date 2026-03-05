from __future__ import annotations

from dataclasses import dataclass
from pyspark.sql import DataFrame, functions as F, types as T


@dataclass(frozen=True)
class StreamingPaths:
    base_out: str

    @property
    def bronze(self) -> str:
        return f"{self.base_out}/bronze/events"

    @property
    def silver(self) -> str:
        return f"{self.base_out}/silver/events_clean"

    @property
    def gold(self) -> str:
        return f"{self.base_out}/gold/events_5min"


EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("event_ts", T.StringType(), True),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("store_id", T.StringType(), True),
    T.StructField("amount", T.DoubleType(), True),
    T.StructField("event_type", T.StringType(), True),
])


def parse_json_value(raw: DataFrame) -> DataFrame:
    # raw has columns: key, value, topic, partition, offset, timestamp...
    return (
        raw.withColumn("value_str", F.col("value").cast("string"))
           .withColumn("json", F.from_json("value_str", EVENT_SCHEMA))
           .select("json.*", "topic", "partition", "offset", "timestamp")
    )


def to_silver(bronze: DataFrame) -> DataFrame:
    silver = (
        bronze
        .withColumn("event_time", F.to_timestamp("event_ts"))
        .withColumn("event_type", F.upper(F.col("event_type")))
        .withColumn("_dq_ok", F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
        .filter(F.col("_dq_ok"))
    )
    return silver


def to_gold(silver: DataFrame) -> DataFrame:
    # 5-minute window aggregates per store
    return (
        silver.withWatermark("event_time", "10 minutes")
             .groupBy(F.window("event_time", "5 minutes"), F.col("store_id"))
             .agg(
                 F.count("*").alias("events"),
                 F.sum("amount").alias("revenue"),
                 F.countDistinct("customer_id").alias("customers"),
             )
             .select(
                 F.col("window.start").alias("window_start"),
                 F.col("window.end").alias("window_end"),
                 "store_id", "events", "revenue", "customers"
             )
    )
