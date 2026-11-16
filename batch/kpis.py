"""Indicateurs batch en Spark SQL sur la couche silver, écrits dans la couche gold (Parquet et JSON).

Soumission : spark-submit --master spark://spark-master:7077 /opt/fraudstream/batch/kpis.py
"""
import argparse

from pyspark.sql import SparkSession

HDFS = "hdfs://namenode:8020/fraudstream"


def rate_by(column: str) -> str:
    return f"""
        SELECT {column}, COUNT(*) AS transactions, SUM(is_fraud) AS frauds,
               ROUND(100 * AVG(is_fraud), 2) AS fraud_rate_pct,
               ROUND(SUM(CASE WHEN is_fraud = 1 THEN transaction_amount ELSE 0 END), 2) AS fraud_amount
        FROM silver GROUP BY {column} ORDER BY fraud_rate_pct DESC, {column}"""


QUERIES = {
    "fraud_by_merchant_category": rate_by("merchant_category"),
    "fraud_by_country": rate_by("country"),
    "fraud_by_payment_method": rate_by("payment_method"),
    "fraud_by_device_type": rate_by("device_type"),
    "fraud_by_failed_attempts": rate_by("failed_attempts"),
    "fraud_by_hour": """
        SELECT hour_of_day, COUNT(*) AS transactions, SUM(is_fraud) AS frauds,
               ROUND(100 * AVG(is_fraud), 2) AS fraud_rate_pct
        FROM silver GROUP BY hour_of_day ORDER BY hour_of_day""",
    "fraud_by_month": """
        SELECT event_month, COUNT(*) AS transactions, SUM(is_fraud) AS frauds,
               ROUND(100 * AVG(is_fraud), 2) AS fraud_rate_pct
        FROM silver GROUP BY event_month ORDER BY event_month""",
    "fraud_by_context": """
        SELECT is_international, is_night_transaction, pin_changed_recently,
               COUNT(*) AS transactions, SUM(is_fraud) AS frauds, ROUND(100 * AVG(is_fraud), 2) AS fraud_rate_pct
        FROM silver GROUP BY is_international, is_night_transaction, pin_changed_recently
        ORDER BY fraud_rate_pct DESC""",
    "fraud_types": """
        SELECT fraud_type, COUNT(*) AS frauds, ROUND(AVG(transaction_amount), 2) AS avg_amount,
               ROUND(AVG(failed_attempts), 2) AS avg_failed_attempts,
               ROUND(100 * AVG(is_international), 1) AS international_pct
        FROM silver WHERE is_fraud = 1 GROUP BY fraud_type ORDER BY frauds DESC""",
    "amount_by_class": """
        SELECT is_fraud, COUNT(*) AS transactions, ROUND(AVG(transaction_amount), 2) AS avg_amount,
               ROUND(percentile_approx(transaction_amount, 0.5), 2) AS median_amount,
               ROUND(percentile_approx(transaction_amount, 0.99), 2) AS p99_amount,
               ROUND(AVG(distance_from_home_km), 1) AS avg_distance_km,
               ROUND(AVG(time_since_last_txn_hrs), 1) AS avg_hours_since_last
        FROM silver GROUP BY is_fraud ORDER BY is_fraud""",
    "customers_with_multiple_frauds": """
        SELECT frauds_per_customer, COUNT(*) AS customers
        FROM (SELECT customer_id, SUM(is_fraud) AS frauds_per_customer FROM silver GROUP BY customer_id)
        WHERE frauds_per_customer > 0 GROUP BY frauds_per_customer ORDER BY frauds_per_customer""",
}


def run_kpis(spark, silver, output=None):
    silver.createOrReplaceTempView("silver")
    results = {}
    for name, sql in QUERIES.items():
        result = spark.sql(sql)
        results[name] = result
        if output:
            result.coalesce(1).write.mode("overwrite").parquet(f"{output}/{name}")
            result.coalesce(1).write.mode("overwrite").json(f"{output}_json/{name}")
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=f"{HDFS}/silver/transactions")
    parser.add_argument("--output", default=f"{HDFS}/gold")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fraudstream-kpis").getOrCreate()
    for name, result in run_kpis(spark, spark.read.parquet(args.input), args.output).items():
        print(f"\n=== {name} ===")
        result.show(24, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
