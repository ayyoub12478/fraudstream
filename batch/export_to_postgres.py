"""Restitution des résultats batch : indicateurs gold et résultats du modèle copiés dans PostgreSQL.

Soumission : spark-submit --master spark://spark-master:7077 --packages org.postgresql:postgresql:42.7.4 \
  /opt/fraudstream/batch/export_to_postgres.py
"""
import argparse
import json
import os

from pyspark.sql import SparkSession

from kpis import QUERIES

HDFS = "hdfs://namenode:8020/fraudstream"


def model_rows(report):
    rows = []
    for kind, result in report["comparison"].items():
        rows.append(("comparaison", result["name"], json.dumps(result["params"]), result["pr_auc"],
                     result["roc_auc"], result["best_threshold"], result["at_best"]["precision"],
                     result["at_best"]["recall"], result["at_best"]["f1"], result["train_seconds"]))
    for entry in report["tuning"]:
        rows.append(("réglage", report["comparison"][report["chosen"]]["name"], json.dumps(entry["params"]),
                     entry["pr_auc"], entry["roc_auc"], entry["threshold"], entry["precision"], entry["recall"], entry["f1"],
                     entry["train_seconds"]))
    test = report["test"]["at_threshold"]
    rows.append(("test", report["comparison"][report["chosen"]]["name"], "modèle retenu", report["test"]["pr_auc"],
                 report["test"]["roc_auc"], None, test["precision"], test["recall"], test["f1"], None))
    return [row[:3] + tuple(None if v is None else float(v) for v in row[3:]) for row in rows]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--gold", default=f"{HDFS}/gold")
    parser.add_argument("--report", default=f"{HDFS}/models/fraud_v1_report")
    parser.add_argument("--jdbc", default="jdbc:postgresql://postgres:5432/fraudstream")
    parser.add_argument("--user", default=os.environ.get("POSTGRES_USER", "fraudstream"))
    parser.add_argument("--password", default=os.environ.get("POSTGRES_PASSWORD", "fraudstream"))
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fraudstream-export").getOrCreate()
    properties = {"user": args.user, "password": args.password, "driver": "org.postgresql.Driver"}
    for name in QUERIES:
        table = spark.read.parquet(f"{args.gold}/{name}")
        (table.write.option("truncate", "true")
         .jdbc(args.jdbc, f"kpi_{name}", mode="overwrite", properties=properties))
        print(f"kpi_{name} : {table.count()} lignes")

    report = json.loads(spark.read.text(args.report).first()[0])
    columns = ["stage", "technique", "params", "pr_auc", "roc_auc", "threshold", "precision", "recall", "f1",
               "train_seconds"]
    schema = ("stage STRING, technique STRING, params STRING, pr_auc DOUBLE, roc_auc DOUBLE, threshold DOUBLE, "
              "precision DOUBLE, recall DOUBLE, f1 DOUBLE, train_seconds DOUBLE")
    metrics = spark.createDataFrame(model_rows(report), schema).select(*columns)
    metrics.write.option("truncate", "true").jdbc(args.jdbc, "model_metrics", mode="overwrite",
                                                  properties=properties)
    print(f"model_metrics : {metrics.count()} lignes")
    spark.stop()


if __name__ == "__main__":
    main()
