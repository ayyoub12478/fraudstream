"""Archivage du flux Kafka dans HDFS (couche bronze) avec Spark Structured Streaming.

Les événements JSON sont écrits en Parquet, partitionnés par mois d'événement. Le checkpoint HDFS garantit
qu'une relance reprend aux derniers offsets traités, sans réécrire les données déjà archivées.

Soumission (depuis infra/) :
  docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/fraudstream/ingestion/kafka_to_hdfs.py --once
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

HDFS = "hdfs://namenode:8020/fraudstream"

EVENT_SCHEMA = StructType([
    StructField("transaction_id", StringType()), StructField("user_id", IntegerType()),
    StructField("card_id", IntegerType()), StructField("event_time", StringType()),
    StructField("amount", DoubleType()), StructField("use_chip", StringType()),
    StructField("merchant_name", StringType()), StructField("merchant_city", StringType()),
    StructField("merchant_state", StringType()), StructField("zip", StringType()),
    StructField("mcc", IntegerType()), StructField("errors", StringType()),
    StructField("is_fraud", IntegerType()), StructField("ingested_at", StringType()),
])


def parse_events(raw):
    """Décode le JSON Kafka ; un message illisible est conservé avec des colonnes nulles pour être compté en silver."""
    return (raw.select(F.col("value").cast("string").alias("json"), "partition", "offset")
            .withColumn("event", F.from_json("json", EVENT_SCHEMA))
            .select("event.*", F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"))
            .withColumn("event_time", F.to_timestamp("event_time"))
            .withColumn("ingested_at", F.to_timestamp("ingested_at"))
            .withColumn("event_month", F.coalesce(F.date_format("event_time", "yyyy-MM"), F.lit("unknown"))))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:19092")
    parser.add_argument("--topic", default="card-transactions")
    parser.add_argument("--output", default=f"{HDFS}/bronze/transactions")
    parser.add_argument("--checkpoint", default=f"{HDFS}/checkpoints/bronze")
    parser.add_argument("--once", action="store_true", help="traite les messages disponibles puis s'arrête")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fraudstream-bronze").getOrCreate()
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 600000)
           .load())
    writer = (parse_events(raw).writeStream.format("parquet")
              .option("path", args.output)
              .option("checkpointLocation", args.checkpoint)
              .partitionBy("event_month")
              .outputMode("append"))
    trigger = {"availableNow": True} if args.once else {"processingTime": "30 seconds"}
    query = writer.trigger(**trigger).start()
    query.awaitTermination()
    progress = query.lastProgress
    if progress:
        print(f"Dernier lot : {progress['numInputRows']} événements, offsets {progress['sources'][0]['endOffset']}")


if __name__ == "__main__":
    main()
