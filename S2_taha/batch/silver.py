"""Couche silver : nettoyage de la couche bronze et rapport qualité.

Les règles sont appliquées dans l'ordre et chaque ligne rejetée n'est comptée qu'une fois.
Soumission : spark-submit --master spark://spark-master:7077 /opt/fraudstream/batch/silver.py
"""
import argparse
import json

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

HDFS = "hdfs://namenode:8020/fraudstream"
REQUIRED = ["transaction_id", "customer_id", "event_time", "merchant_category", "transaction_amount", "is_fraud"]
CITY_COUNTRY = {
    "New York": "USA", "Los Angeles": "USA", "London": "UK", "Manchester": "UK", "Toronto": "Canada",
    "Vancouver": "Canada", "Paris": "France", "Lyon": "France", "Berlin": "Germany", "Munich": "Germany",
    "Mumbai": "India", "Delhi": "India", "Tokyo": "Japan", "Osaka": "Japan", "Sydney": "Australia",
    "Melbourne": "Australia", "São Paulo": "Brazil", "Rio": "Brazil", "Mexico City": "Mexico",
    "Guadalajara": "Mexico",
}
VALID_RANGES = {
    "transaction_amount": (0.01, None), "account_balance": (0, None), "customer_age": (18, 100),
    "credit_score": (300, 850), "hour_of_day": (0, 23), "distance_from_home_km": (0, None),
    "time_since_last_txn_hrs": (0, None), "failed_attempts": (0, None), "is_fraud": (0, 1),
}


def out_of_range():
    condition = F.lit(False)
    for column, (low, high) in VALID_RANGES.items():
        if low is not None:
            condition = condition | (F.col(column) < low)
        if high is not None:
            condition = condition | (F.col(column) > high)
    return condition


def clean(bronze: DataFrame):
    """Retourne (silver, rapport) ; le rapport compte les lignes rejetées par règle."""
    stats = {"input_rows": bronze.count()}

    missing = F.lit(False)
    for column in REQUIRED:
        missing = missing | F.col(column).isNull()
    stats["rejected_missing_or_unparsable"] = bronze.filter(missing).count()
    df = bronze.filter(~missing)

    invalid = out_of_range()
    stats["rejected_out_of_range"] = df.filter(invalid).count()
    df = df.filter(~invalid)

    first_seen = Window.partitionBy("transaction_id").orderBy("ingested_at", "kafka_offset")
    df = df.withColumn("_rank", F.row_number().over(first_seen))
    stats["rejected_duplicates"] = df.filter(F.col("_rank") > 1).count()
    df = df.filter(F.col("_rank") == 1).drop("_rank")

    city_country = F.create_map(*[F.lit(x) for pair in CITY_COUNTRY.items() for x in pair])
    silver = (df.withColumn("event_date", F.to_date("event_time"))
                .withColumn("event_year", F.year("event_time"))
                .withColumn("day_of_week", F.date_format("event_time", "E"))
                .withColumn("city_country_mismatch",
                            (city_country[F.col("city")].isNotNull()
                             & (city_country[F.col("city")] != F.col("country"))).cast("int"))
                .drop("kafka_partition", "kafka_offset"))
    stats["accepted_rows"] = stats["input_rows"] - sum(v for k, v in stats.items() if k.startswith("rejected_"))
    return silver, stats


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=f"{HDFS}/bronze/transactions")
    parser.add_argument("--output", default=f"{HDFS}/silver/transactions")
    parser.add_argument("--report", default=f"{HDFS}/silver/_quality_report")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fraudstream-silver").getOrCreate()
    silver, stats = clean(spark.read.parquet(args.input))
    silver.write.mode("overwrite").partitionBy("event_month").parquet(args.output)

    written = spark.read.parquet(args.output)
    stats["fraud_rows"] = written.filter("is_fraud = 1").count()
    stats["city_country_mismatch_rows"] = written.filter("city_country_mismatch = 1").count()
    report = json.dumps(stats, indent=2)
    spark.createDataFrame([(report,)], ["report"]).coalesce(1).write.mode("overwrite").text(args.report)
    print("RAPPORT QUALITÉ SILVER")
    print(report)
    spark.stop()


if __name__ == "__main__":
    main()
