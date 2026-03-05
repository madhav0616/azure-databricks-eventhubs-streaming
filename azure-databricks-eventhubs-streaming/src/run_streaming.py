from __future__ import annotations

import argparse
from pathlib import Path

from src.common.spark import build_spark
from src.streaming.sources import read_kafka, read_eventhubs_kafka_endpoint
from src.streaming.pipeline import StreamingPaths, parse_json_value, to_silver, to_gold


def main() -> None:
    parser = argparse.ArgumentParser(description="Run streaming pipeline (Event Hubs/Kafka) → Delta Bronze/Silver/Gold")
    parser.add_argument("--mode", choices=["kafka", "eventhubs"], required=True, help="Source mode.")
    parser.add_argument("--out", required=True, help="Base output folder for lakehouse tables.")
    parser.add_argument("--topic", default="orders-events", help="Kafka/EventHub topic.")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap or EventHubs kafka endpoint.")
    parser.add_argument("--sasl_jaas", default="", help="EventHubs SASL JAAS config (required for eventhubs mode).")
    args = parser.parse_args()

    out = str(Path(args.out).resolve())
    paths = StreamingPaths(base_out=out)

    spark = build_spark("azure-eventhubs-streaming")

    if args.mode == "kafka":
        raw = read_kafka(spark, args.bootstrap, args.topic)
    else:
        if not args.sasl_jaas:
            raise ValueError("--sasl_jaas is required for eventhubs mode")
        raw = read_eventhubs_kafka_endpoint(spark, args.bootstrap, args.topic, args.sasl_jaas)

    bronze = parse_json_value(raw)

    bronze_q = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{out}/_checkpoints/bronze")
        .start(paths.bronze)
    )

    # Silver
    silver = to_silver(bronze)
    silver_q = (
        silver.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{out}/_checkpoints/silver")
        .start(paths.silver)
    )

    # Gold aggregates
    gold = to_gold(silver)
    gold_q = (
        gold.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{out}/_checkpoints/gold")
        .start(paths.gold)
    )

    print("✅ Streaming started. Press Ctrl+C to stop.")
    spark.streams.awaitAnyTermination()

    # Not reached normally
    bronze_q.stop(); silver_q.stop(); gold_q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
