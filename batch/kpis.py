"""Indicateurs batch en Spark SQL sur la couche silver, écrits dans la couche gold (Parquet et JSON).

Soumission : spark-submit --master spark://spark-master:7077 /opt/fraudstream/batch/kpis.py
"""
import argparse

from pyspark.sql import SparkSession

HDFS = "hdfs://namenode:8020/fraudstream"


def rate_by(column: str, min_rows: int = 0) -> str:
    return f"""
        SELECT {column}, COUNT(*) AS transactions, SUM(is_fraud) AS frauds,
               ROUND(100 * AVG(is_fraud), 3) AS fraud_rate_pct,
               ROUND(SUM(CASE WHEN is_fraud = 1 THEN amount ELSE 0 END), 2) AS fraud_amount
        FROM silver GROUP BY {column} HAVING COUNT(*) >= {min_rows}
        ORDER BY fraud_rate_pct DESC"""


QUERIES = {
    "fraud_by_channel": rate_by("channel"),
    "fraud_by_use_chip": rate_by("use_chip"),
    "fraud_by_card_type": rate_by("card_type"),
    "fraud_by_card_brand": rate_by("card_brand"),
    "fraud_by_dark_web": rate_by("card_on_dark_web"),
    "fraud_by_mcc": rate_by("mcc", 10000),
    "fraud_by_hour": """
        SELECT hour_of_day, COUNT(*) AS transactions, SUM(is_fraud) AS frauds,
               ROUND(100 * AVG(is_fraud), 3) AS fraud_rate_pct
        FROM silver GROUP BY hour_of_day ORDER BY hour_of_day""",
    "fraud_by_month": """
        SELECT event_month, COUNT(*) AS transactions, SUM(is_fraud) AS frauds,
               ROUND(100 * AVG(is_fraud), 3) AS fraud_rate_pct
        FROM silver GROUP BY event_month ORDER BY event_month""",
    "fraud_by_error": """
        SELECT error, SUM(flag) AS transactions, SUM(flag * is_fraud) AS frauds,
               ROUND(100 * SUM(flag * is_fraud) / SUM(flag), 3) AS fraud_rate_pct
        FROM (SELECT is_fraud,
                     stack(8, 'aucune erreur', 1 - has_error, 'solde insuffisant', err_insufficient_balance,
                           'mauvais PIN', err_bad_pin, 'incident technique', err_technical_glitch,
                           'mauvais numéro de carte', err_bad_card_number, 'mauvaise expiration', err_bad_expiration,
                           'mauvais CVV', err_bad_cvv, 'mauvais code postal', err_bad_zipcode) AS (error, flag)
              FROM silver)
        GROUP BY error ORDER BY fraud_rate_pct DESC""",
    "amount_by_class": """
        SELECT is_fraud, COUNT(*) AS transactions, ROUND(AVG(amount), 2) AS avg_amount,
               ROUND(percentile_approx(amount, 0.5), 2) AS median_amount,
               ROUND(percentile_approx(amount, 0.99), 2) AS p99_amount
        FROM silver GROUP BY is_fraud ORDER BY is_fraud""",
    "fraud_by_fico_band": """
        SELECT CASE WHEN fico_score < 650 THEN '< 650' WHEN fico_score < 700 THEN '650-699'
                    WHEN fico_score < 750 THEN '700-749' ELSE '>= 750' END AS fico_band,
               COUNT(*) AS transactions, SUM(is_fraud) AS frauds, ROUND(100 * AVG(is_fraud), 3) AS fraud_rate_pct
        FROM silver GROUP BY 1 ORDER BY 1""",
    "frauds_per_card": """
        SELECT frauds_on_card, COUNT(*) AS cards
        FROM (SELECT user_id, card_id, SUM(is_fraud) AS frauds_on_card FROM silver GROUP BY user_id, card_id)
        WHERE frauds_on_card > 0 GROUP BY frauds_on_card ORDER BY frauds_on_card""",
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
        result.show(30, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
