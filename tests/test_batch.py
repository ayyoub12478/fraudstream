from datetime import datetime

import pytest

pytest.importorskip("pyspark")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield session
    session.stop()


def events(spark, rows):
    columns = ["transaction_id", "user_id", "card_id", "event_time", "amount", "merchant_city", "merchant_state",
               "mcc", "errors", "is_fraud", "ingested_at", "kafka_offset", "kafka_partition"]
    return spark.createDataFrame(rows, columns)


def test_silver_rejects_invalid_rows_and_duplicates(spark):
    from silver import clean

    t = datetime(2019, 1, 1)
    rows = [("T1", 0, 0, t, 10.0, "Paris", "France", 5411, None, 0, t, 1, 0),
            ("T1", 0, 0, t, 10.0, "Paris", "France", 5411, None, 0, t, 2, 0),
            ("T2", 0, 0, t, 10.0, "Paris", "France", 12, None, 0, t, 3, 0),
            (None, 0, 0, t, 10.0, "Paris", "France", 5411, None, 0, t, 4, 0)]
    _, stats = clean(events(spark, rows))
    assert (stats["rejected_missing_or_unparsable"], stats["rejected_out_of_range"],
            stats["rejected_duplicates"], stats["accepted_rows"]) == (1, 1, 1, 1)


def test_enrich_sets_channel_and_errors(spark):
    from silver import enrich

    t = datetime(2019, 1, 1, 22, 0)
    rows = [("T1", 0, 0, t, 50.0, "Rome", "Italy", 5411, "Bad PIN", 1, t, 1, 0),
            ("T2", 0, 0, t, 20.0, "ONLINE", None, 5311, None, 0, t, 2, 0),
            ("T3", 0, 0, t, 20.0, "La Verne", "CA", 5311, None, 0, t, 3, 0)]
    users = spark.createDataFrame([(0, "CA")], ["user_id", "home_state"])
    cards = spark.createDataFrame([(0, 0, 2015, 2010)], ["user_id", "card_id", "pin_year", "account_open_year"])
    result = {r["transaction_id"]: r for r in enrich(events(spark, rows), users, cards).collect()}
    assert result["T1"]["channel"] == "magasin, étranger" and result["T1"]["err_bad_pin"] == 1
    assert result["T2"]["channel"] == "en ligne" and result["T2"]["online"] == 1
    assert result["T3"]["channel"] == "magasin, état du client" and result["T3"]["out_of_state"] == 0


def test_history_features_flag_first_use(spark):
    from features import history_features

    rows = [("T1", 0, 0, datetime(2019, 1, 1), 10.0, 5411, "CA", 0),
            ("T2", 0, 0, datetime(2019, 1, 2), 30.0, 5411, "CA", 0),
            ("T3", 0, 0, datetime(2019, 1, 3), 100.0, 5912, "Italy", 0)]
    df = spark.createDataFrame(rows, ["transaction_id", "user_id", "card_id", "event_time", "amount", "mcc",
                                      "merchant_state", "online"])
    result = {r["transaction_id"]: r for r in history_features(df).collect()}
    assert result["T2"]["new_mcc"] == 0 and result["T3"]["new_mcc"] == 1
    assert result["T3"]["new_merchant_state"] == 1
    assert result["T3"]["amount_ratio"] == pytest.approx(100 / 21)
