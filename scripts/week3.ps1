# Semaine 3 : entraînement, comparaison, réglage et sauvegarde du modèle fraud_v1 sur le cluster.
# Prérequis : couche silver construite (scripts/week2.ps1).
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$ml = "/opt/fraudstream/ml"
$submit = "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 --conf spark.sql.shuffle.partitions=16 --executor-memory 1800m"
$pyFiles = "--py-files $ml/features.py,$ml/dataset.py,$ml/metrics.py,$ml/evaluation.py"

Push-Location (Join-Path $root "infra")
try {
    docker compose exec -T spark-master sh -c "$submit --py-files $ml/features.py $ml/build_features.py"
    docker compose exec -T spark-master sh -c "$submit $pyFiles $ml/train.py"
    docker compose exec -T namenode hdfs dfs -ls /fraudstream/models
}
finally {
    Pop-Location
}
