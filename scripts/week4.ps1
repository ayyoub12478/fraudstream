# Semaine 4 : restitution dans PostgreSQL, notation en temps réel et tableau de bord.
# Prérequis : modèle fraud_v1 enregistré dans HDFS (scripts/week3.ps1).
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$submit = "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 --conf spark.jars.ivy=/tmp/.ivy --total-executor-cores 1"
$packages = "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.4"

Push-Location (Join-Path $root "infra")
try {
    docker compose up -d --build postgres dashboard
    docker compose exec -T spark-master sh -c "$submit $packages --py-files /opt/fraudstream/batch/kpis.py /opt/fraudstream/batch/export_to_postgres.py"
    docker compose exec -d spark-master sh -c "$submit $packages --py-files /opt/fraudstream/ingestion/kafka_to_hdfs.py,/opt/fraudstream/batch/silver.py,/opt/fraudstream/ml/features.py /opt/fraudstream/streaming/score_stream.py > /tmp/score_stream.log 2>&1"
    Write-Host "Notation en temps réel démarrée. Rejouer des transactions avec :"
    Write-Host "  python ingestion/producer.py --start 2019-12-01 --rate 200"
    Write-Host "Tableau de bord : http://localhost:8501"
}
finally {
    Pop-Location
}
