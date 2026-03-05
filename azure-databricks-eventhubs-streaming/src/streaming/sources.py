from __future__ import annotations

from pyspark.sql import DataFrame


def read_kafka(spark, bootstrap_servers: str, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )


def read_eventhubs_kafka_endpoint(
    spark,
    bootstrap_servers: str,
    topic: str,
    sasl_jaas_config: str,
) -> DataFrame:
    # Event Hubs Kafka endpoint uses SASL_SSL + PLAIN
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", sasl_jaas_config)
        .load()
    )
