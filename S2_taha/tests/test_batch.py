from datetime import datetime

import pytest

pyspark = pytest.importorskip("pyspark")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield session
    session.stop()


def test_silver_rejects_invalid_rows_and_duplicates(spark):
    from silver import clean

    base = dict(customer_id="C1", event_time=datetime(2024, 1, 1), country="UK", city="Paris",
                merchant_category="Grocery", transaction_amount=10.0, account_balance=100.0, customer_age=30,
                credit_score=700, hour_of_day=0, distance_from_home_km=1.0, time_since_last_txn_hrs=1.0,
                failed_attempts=0, is_fraud=0, ingested_at=datetime(2026, 1, 1), kafka_offset=1, kafka_partition=0)
    rows = [dict(base, transaction_id="T1"), dict(base, transaction_id="T1", kafka_offset=2),
            dict(base, transaction_id="T2", transaction_amount=-5.0), dict(base, transaction_id=None)]
    silver, stats = clean(spark.createDataFrame(rows))
    assert stats["rejected_missing_or_unparsable"] == 1
    assert stats["rejected_out_of_range"] == 1
    assert stats["rejected_duplicates"] == 1
    assert silver.first()["city_country_mismatch"] == 1


def test_fraud_rate_by_category(spark):
    from kpis import rate_by

    rows = [("Jewelry", 1, 100.0), ("Jewelry", 0, 50.0), ("Grocery", 0, 10.0)]
    spark.createDataFrame(rows, ["merchant_category", "is_fraud", "transaction_amount"]).createOrReplaceTempView(
        "silver")
    result = {r["merchant_category"]: (r["fraud_rate_pct"], r["fraud_amount"])
              for r in spark.sql(rate_by("merchant_category")).collect()}
    assert result == {"Jewelry": (50.0, 100.0), "Grocery": (0.0, 0.0)}
