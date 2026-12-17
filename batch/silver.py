"""Couche silver : nettoyage de la couche bronze, enrichissement par les profils client et carte, rapport qualité.

Les tables de référence (clients et cartes) sont chargées dans HDFS sans les données personnelles (nom, adresse,
numéro de carte, CVV). La fonction enrich() est partagée avec le job de streaming.
Soumission : spark-submit --master spark://spark-master:7077 /opt/fraudstream/batch/silver.py
"""
import argparse
import json

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

HDFS = "hdfs://namenode:8020/fraudstream"
RAW = "file:///opt/fraudstream/data/raw"
REQUIRED = ["transaction_id", "user_id", "card_id", "event_time", "amount", "mcc", "is_fraud"]
ERRORS = {"err_insufficient_balance": "Insufficient Balance", "err_bad_pin": "Bad PIN",
          "err_technical_glitch": "Technical Glitch", "err_bad_card_number": "Bad Card Number",
          "err_bad_expiration": "Bad Expiration", "err_bad_cvv": "Bad CVV", "err_bad_zipcode": "Bad Zipcode"}


def money(column):
    return F.regexp_replace(F.col(column), r"[$,]", "").cast("double")


def load_reference(spark, raw=RAW):
    """Profils client et carte, sans données personnelles ; user_id = rang du client dans le fichier."""
    users = (spark.read.option("header", True).csv(f"{raw}/users.csv").coalesce(1)
             .withColumn("user_id", F.monotonically_increasing_id().cast("int"))
             .select("user_id", F.col("Current Age").cast("int").alias("age"), F.col("Gender").alias("gender"),
                     F.col("State").alias("home_state"), money("Yearly Income - Person").alias("yearly_income"),
                     money("Total Debt").alias("total_debt"), F.col("FICO Score").cast("int").alias("fico_score"),
                     F.col("Num Credit Cards").cast("int").alias("num_cards")))
    cards = (spark.read.option("header", True).csv(f"{raw}/cards.csv")
             .select(F.col("User").cast("int").alias("user_id"), F.col("CARD INDEX").cast("int").alias("card_id"),
                     F.col("Card Brand").alias("card_brand"), F.col("Card Type").alias("card_type"),
                     (F.col("Has Chip") == "YES").cast("int").alias("has_chip"),
                     money("Credit Limit").alias("credit_limit"),
                     F.substring("Acct Open Date", 4, 4).cast("int").alias("account_open_year"),
                     F.col("Year PIN last Changed").cast("int").alias("pin_year"),
                     (F.col("Card on Dark Web") == "Yes").cast("int").alias("card_on_dark_web")))
    return users, cards


def clean(bronze: DataFrame):
    """Retourne (transactions valides, rapport) ; chaque ligne rejetée n'est comptée qu'une fois."""
    stats = {"input_rows": bronze.count()}
    missing = F.lit(False)
    for column in REQUIRED:
        missing = missing | F.col(column).isNull()
    stats["rejected_missing_or_unparsable"] = bronze.filter(missing).count()
    df = bronze.filter(~missing)

    invalid = (~F.col("user_id").between(0, 1999) | ~F.col("card_id").between(0, 9)
               | ~F.col("mcc").between(1000, 9999) | (F.abs("amount") > 100000) | ~F.col("is_fraud").isin(0, 1))
    stats["rejected_out_of_range"] = df.filter(invalid).count()
    df = df.filter(~invalid)

    first_seen = Window.partitionBy("transaction_id").orderBy("ingested_at", "kafka_offset")
    df = df.withColumn("_rank", F.row_number().over(first_seen))
    stats["rejected_duplicates"] = df.filter(F.col("_rank") > 1).count()
    df = df.filter(F.col("_rank") == 1).drop("_rank", "kafka_partition", "kafka_offset")
    stats["accepted_rows"] = stats["input_rows"] - sum(v for k, v in stats.items() if k.startswith("rejected_"))
    return df, stats


def enrich(df: DataFrame, users: DataFrame, cards: DataFrame) -> DataFrame:
    """Ajoute le profil client et carte, le canal de la transaction et les indicateurs d'erreur."""
    df = df.join(F.broadcast(users), "user_id", "left").join(F.broadcast(cards), ["user_id", "card_id"], "left")
    online = F.col("merchant_city") == "ONLINE"
    foreign = F.length("merchant_state") > 2
    other_state = ~online & (F.col("merchant_state") != F.col("home_state"))
    df = (df.withColumn("online", online.cast("int"))
            .withColumn("foreign", F.coalesce(foreign, F.lit(False)).cast("int"))
            .withColumn("out_of_state", F.coalesce(other_state, F.lit(False)).cast("int"))
            .withColumn("channel", F.when(online, "en ligne").when(foreign, "magasin, étranger")
                        .when(other_state, "magasin, autre état").otherwise("magasin, état du client"))
            .withColumn("is_refund", (F.col("amount") < 0).cast("int"))
            .withColumn("hour_of_day", F.hour("event_time"))
            .withColumn("day_of_week", F.dayofweek("event_time"))
            .withColumn("years_since_pin_change", F.year("event_time") - F.col("pin_year"))
            .withColumn("account_age_years", F.year("event_time") - F.col("account_open_year")))
    for column, label in ERRORS.items():
        df = df.withColumn(column, F.coalesce(F.col("errors").contains(label), F.lit(False)).cast("int"))
    return df.withColumn("has_error", F.col("errors").isNotNull().cast("int"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=f"{HDFS}/bronze/transactions")
    parser.add_argument("--output", default=f"{HDFS}/silver/transactions")
    parser.add_argument("--reference", default=f"{HDFS}/reference")
    parser.add_argument("--report", default=f"{HDFS}/silver/_quality_report")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fraudstream-silver").getOrCreate()
    users, cards = load_reference(spark)
    users.write.mode("overwrite").parquet(f"{args.reference}/users")
    cards.write.mode("overwrite").parquet(f"{args.reference}/cards")
    users, cards = spark.read.parquet(f"{args.reference}/users"), spark.read.parquet(f"{args.reference}/cards")

    valid, stats = clean(spark.read.parquet(args.input))
    enrich(valid, users, cards).write.mode("overwrite").partitionBy("event_month").parquet(args.output)

    written = spark.read.parquet(args.output)
    stats["fraud_rows"] = written.filter("is_fraud = 1").count()
    stats["users"], stats["cards"] = users.count(), cards.count()
    stats["rows_without_card_profile"] = written.filter("card_type IS NULL").count()
    report = json.dumps(stats, indent=2)
    spark.createDataFrame([(report,)], ["report"]).coalesce(1).write.mode("overwrite").text(args.report)
    print("RAPPORT QUALITÉ SILVER")
    print(report)
    spark.stop()


if __name__ == "__main__":
    main()
