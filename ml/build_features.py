"""Construction de la table de variables (batch) et de l'instantané des profils de carte (pour le streaming).

Soumission : spark-submit --master spark://spark-master:7077 --py-files /opt/fraudstream/ml/features.py \
  /opt/fraudstream/ml/build_features.py
"""
import argparse

from pyspark.sql import SparkSession, functions as F

from features import card_profiles, history_features

HDFS = "hdfs://namenode:8020/fraudstream"
PROFILE_CUTOFF = "2019-06-30"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=f"{HDFS}/silver/transactions")
    parser.add_argument("--output", default=f"{HDFS}/features/transactions")
    parser.add_argument("--profiles", default=f"{HDFS}/profiles")
    parser.add_argument("--cutoff", default=PROFILE_CUTOFF, help="dernière date incluse dans l'instantané des profils")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fraudstream-features").getOrCreate()
    silver = spark.read.parquet(args.input)
    history_features(silver).write.mode("overwrite").partitionBy("event_month").parquet(args.output)

    amounts, known_mcc, known_state = card_profiles(silver.filter(F.to_date("event_time") <= args.cutoff))
    for name, table in (("amounts", amounts), ("known_mcc", known_mcc), ("known_state", known_state)):
        table.coalesce(4).write.mode("overwrite").parquet(f"{args.profiles}/{name}")
        print(f"profil {name} : {spark.read.parquet(f'{args.profiles}/{name}').count():,} lignes")

    features = spark.read.parquet(args.output)
    print(f"table de variables : {features.count():,} transactions")
    (features.groupBy("new_mcc", "new_merchant_state").agg(F.count("*").alias("transactions"),
                                                           F.round(100 * F.avg("is_fraud"), 3).alias("fraud_rate_pct"))
     .orderBy("new_mcc", "new_merchant_state").show())
    spark.stop()


if __name__ == "__main__":
    main()
