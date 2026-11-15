#!/usr/bin/env sh
# Semaine 2 : publication de l'historique dans Kafka, archivage bronze, couche silver et indicateurs gold.
set -e
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SUBMIT="/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 --conf spark.sql.shuffle.partitions=16 --conf spark.jars.ivy=/tmp/.ivy"
KAFKA_PACKAGE="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

cd "$ROOT/infra"
docker compose exec -T namenode sh -c "hdfs dfs -mkdir -p /fraudstream && hdfs dfs -chown -R spark:spark /fraudstream"
python3 "$ROOT/ingestion/producer.py"
docker compose exec -T spark-master sh -c "$SUBMIT $KAFKA_PACKAGE /opt/fraudstream/ingestion/kafka_to_hdfs.py --once"
docker compose exec -T spark-master sh -c "$SUBMIT /opt/fraudstream/batch/silver.py"
docker compose exec -T spark-master sh -c "$SUBMIT /opt/fraudstream/batch/kpis.py"
docker compose exec -T namenode hdfs dfs -du -h /fraudstream
