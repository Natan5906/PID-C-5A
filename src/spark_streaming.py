from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.streaming_processor import StreamingProcessor


_LOGGER = logging.getLogger(__name__)


def send_json_to_kafka(
    spark: SparkSession,
    topic: str,
    bootstrap: str,
    rows: tuple[dict[str, object], ...],
) -> None:
    if not rows:
        return
    dataframe = spark.createDataFrame(
        [(json.dumps(row, separators=(",", ":")),) for row in rows],
        ["value"],
    )
    (
        dataframe.write
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", topic)
        .save()
    )


def process_batch(
    spark: SparkSession,
    batch: DataFrame,
    batch_id: int,
    kafka_bootstrap: str,
    aggregate_topic: str,
    alert_topic: str,
    pue_topic: str,
    processor: StreamingProcessor,
) -> None:
    del batch_id
    records: list[dict[str, object]] = []
    json_rows = (
        batch.selectExpr("CAST(value AS STRING) AS json")
        .where(F.col("json").isNotNull())
        .toLocalIterator()
    )
    for row in json_rows:
        try:
            payload = json.loads(row["json"])
        except json.JSONDecodeError:
            _LOGGER.warning("Skipping malformed telemetry JSON in Spark batch")
            continue
        if not isinstance(payload, dict):
            _LOGGER.warning("Skipping non-object telemetry JSON in Spark batch")
            continue
        records.append(payload)

    output = processor.process_batch(records, now=datetime.now(timezone.utc))
    send_json_to_kafka(spark, aggregate_topic, kafka_bootstrap, output.aggregates)
    send_json_to_kafka(spark, alert_topic, kafka_bootstrap, output.alerts)
    send_json_to_kafka(spark, pue_topic, kafka_bootstrap, output.pue)


def build_stream(
    spark: SparkSession,
    kafka_bootstrap: str,
    kafka_raw_topic: str,
) -> DataFrame:
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_raw_topic)
        .option("startingOffsets", "latest")
        .load()
        .select("value")
    )
    heartbeat_ticks = (
        spark.readStream
        .format("rate")
        .option("rowsPerSecond", 1)
        .load()
        .select(F.lit(None).cast("binary").alias("value"))
    )
    return kafka_stream.unionByName(heartbeat_ticks)


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
    )
    parser.add_argument(
        "--kafka-raw-topic",
        default=os.getenv("KAFKA_RAW_TOPIC", "datacenter.telemetry"),
    )
    parser.add_argument("--aggregate-topic", default="datacenter.rack.aggregate")
    parser.add_argument("--alert-topic", default="datacenter.alert")
    parser.add_argument("--pue-topic", default="datacenter.pue")
    args = parser.parse_args(list(argv) if argv is not None else None)

    spark = (
        SparkSession.builder
        .appName("Topic5A-Streaming")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        )
        .getOrCreate()
    )
    processor = StreamingProcessor()
    stream = build_stream(spark, args.kafka_bootstrap, args.kafka_raw_topic)
    query = stream.writeStream.foreachBatch(
        lambda batch, batch_id: process_batch(
            spark,
            batch,
            batch_id,
            args.kafka_bootstrap,
            args.aggregate_topic,
            args.alert_topic,
            args.pue_topic,
            processor,
        )
    ).trigger(processingTime="10 seconds").start()
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
