"""Voie chaude : notation en temps réel des transactions Kafka avec le modèle fraud_v1.

Au démarrage, le job charge depuis HDFS le PipelineModel (préparation comprise), son seuil d'alerte, les profils
client et carte et l'instantané des profils de comportement. Chaque micro-lot est enrichi comme en batch (mêmes
fonctions), noté, puis écrit dans PostgreSQL : insertion dans une table de transit, puis
INSERT ... ON CONFLICT DO NOTHING vers predictions. Avec le checkpoint HDFS, une relance reprend aux derniers
offsets et un lot rejoué ne crée aucun doublon.

Soumission (depuis infra/) :
  docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.4 \
    --py-files /opt/fraudstream/ingestion/kafka_to_hdfs.py,/opt/fraudstream/batch/silver.py,/opt/fraudstream/ml/features.py \
    /opt/fraudstream/streaming/score_stream.py
"""
import argparse
import json
import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from features import stream_features
from kafka_to_hdfs import parse_events
from silver import enrich

HDFS = "hdfs://namenode:8020/fraudstream"
PREDICTION_COLUMNS = ["transaction_id", "user_id", "card_id", "event_time", "amount", "use_chip", "channel",
                      "merchant_city", "merchant_state", "mcc", "new_mcc", "new_merchant_state",
                      "fraud_probability", "is_alert", "is_fraud", "model_version", "ingested_at", "scored_at"]
UPSERT = f"""
INSERT INTO predictions ({", ".join(PREDICTION_COLUMNS)})
SELECT {", ".join(PREDICTION_COLUMNS)} FROM predictions_stage
ON CONFLICT (transaction_id) DO NOTHING
"""


def make_writer(jdbc_url, user, password):
    properties = {"user": user, "password": password, "driver": "org.postgresql.Driver"}

    def write_batch(batch, batch_id):
        rows = batch.count()
        if rows == 0:
            return
        batch.write.jdbc(jdbc_url, "predictions_stage", mode="overwrite", properties=properties)
        jvm = batch.sparkSession.sparkContext._jvm
        connection = jvm.java.sql.DriverManager.getConnection(jdbc_url, user, password)
        try:
            inserted = connection.createStatement().executeUpdate(UPSERT)
        finally:
            connection.close()
        alerts = batch.filter("is_alert").count()
        print(f"[stream] lot {batch_id} : {rows} transactions notées, {inserted} nouvelles lignes, {alerts} alertes",
              flush=True)

    return write_batch


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:19092")
    parser.add_argument("--topic", default="card-transactions")
    parser.add_argument("--model", default=f"{HDFS}/models/fraud_v1")
    parser.add_argument("--checkpoint", default=f"{HDFS}/checkpoints/scoring")
    parser.add_argument("--jdbc", default="jdbc:postgresql://postgres:5432/fraudstream")
    parser.add_argument("--user", default=os.environ.get("POSTGRES_USER", "fraudstream"))
    parser.add_argument("--password", default=os.environ.get("POSTGRES_PASSWORD", "fraudstream"))
    parser.add_argument("--starting-offsets", default="latest")
    parser.add_argument("--trigger", default="5 seconds")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fraudstream-scoring").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    model = PipelineModel.load(args.model)
    metadata = json.loads(spark.read.text(args.model + "_meta").first()[0])
    threshold = float(metadata["threshold"])
    users, cards = spark.read.parquet(f"{HDFS}/reference/users"), spark.read.parquet(f"{HDFS}/reference/cards")
    profiles = [spark.read.parquet(f"{HDFS}/profiles/{name}").cache() for name in ("amounts", "known_mcc", "known_state")]
    print(f"[stream] modèle {metadata['model']} ({metadata['technique']}) chargé, seuil d'alerte {threshold}",
          flush=True)

    events = parse_events(spark.readStream.format("kafka")
                          .option("kafka.bootstrap.servers", args.bootstrap)
                          .option("subscribe", args.topic)
                          .option("startingOffsets", args.starting_offsets)
                          .option("maxOffsetsPerTrigger", 20000)
                          .load())
    enriched = stream_features(enrich(events.filter(F.col("transaction_id").isNotNull()), users, cards), *profiles)
    predictions = (model.transform(enriched)
                   .withColumn("fraud_probability", F.round(vector_to_array("probability")[1], 4))
                   .withColumn("is_alert", F.col("fraud_probability") >= threshold)
                   .withColumn("model_version", F.lit(metadata["model"]))
                   .withColumn("scored_at", F.current_timestamp())
                   .select(*PREDICTION_COLUMNS))
    query = (predictions.writeStream
             .foreachBatch(make_writer(args.jdbc, args.user, args.password))
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime=args.trigger)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
