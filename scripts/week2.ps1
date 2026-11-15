# Semaine 2 : publication de l'historique dans Kafka, archivage bronze, couche silver et indicateurs gold.
# Prérequis : cluster démarré (docker compose up -d dans infra/) et CSV dans data/raw/.
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$submit = "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 --conf spark.sql.shuffle.partitions=16 --conf spark.jars.ivy=/tmp/.ivy"
$kafkaPackage = "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

Push-Location (Join-Path $root "infra")
try {
    docker compose exec -T namenode sh -c "hdfs dfs -mkdir -p /fraudstream && hdfs dfs -chown -R spark:spark /fraudstream"
    python (Join-Path $root "ingestion/producer.py")
    docker compose exec -T spark-master sh -c "$submit $kafkaPackage /opt/fraudstream/ingestion/kafka_to_hdfs.py --once"
    docker compose exec -T spark-master sh -c "$submit /opt/fraudstream/batch/silver.py"
    docker compose exec -T spark-master sh -c "$submit /opt/fraudstream/batch/kpis.py"
    docker compose exec -T namenode hdfs dfs -du -h /fraudstream
}
finally {
    Pop-Location
}
