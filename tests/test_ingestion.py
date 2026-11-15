import json

import pandas as pd

from inspect_data import inventory
from producer import load_events, to_event

SPLIT = {"train_end": "2022-12-31", "validation_end": "2023-12-31"}


def make_csv(tmp_path):
    rows = [
        ["TXN2", "CUST1", "2024-01-02", "23:30:00", 23, 0, 1, "France", "Paris", "Jewelry", "Credit Card", "Mobile",
         30, 700, 2.5, 1000.0, 950.0, 150, 20, 300.0, 0.5, 1, 3, 1, 1, "Phishing"],
        ["TXN1", "CUST2", "2021-05-01", "10:00:00", 10, 1, 0, "UK", "London", "Grocery", "Debit Card", "POS Terminal",
         45, 650, 8.0, 5000.0, 20.0, 140, 18, 2.0, 12.0, 0, 0, 0, 0, None],
    ]
    columns = ["transaction_id", "customer_id", "transaction_date", "transaction_time", "hour_of_day", "is_weekend",
               "is_night_transaction", "country", "city", "merchant_category", "payment_method", "device_type",
               "customer_age", "credit_score", "account_age_years", "account_balance", "transaction_amount",
               "num_prev_transactions", "transaction_freq_monthly", "distance_from_home_km",
               "time_since_last_txn_hrs", "is_international", "failed_attempts", "pin_changed_recently", "is_fraud",
               "fraud_type"]
    path = tmp_path / "sample.csv"
    pd.DataFrame(rows, columns=columns).to_csv(path, index=False)
    return path


def test_events_are_replayed_in_chronological_order(tmp_path):
    events = load_events(make_csv(tmp_path))
    assert list(events["transaction_id"]) == ["TXN1", "TXN2"]


def test_event_is_serialisable_with_typed_fields(tmp_path):
    row = load_events(make_csv(tmp_path)).to_dict("records")[1]
    event = to_event(row, "2026-11-15T10:00:00Z")
    decoded = json.loads(json.dumps(event))
    assert decoded["event_time"] == "2024-01-02T23:30:00"
    assert decoded["failed_attempts"] == 3 and isinstance(decoded["transaction_amount"], float)
    assert decoded["fraud_type"] == "Phishing"


def test_inventory_detects_label_and_city_inconsistency(tmp_path):
    df = pd.read_csv(make_csv(tmp_path))
    df.loc[0, "city"] = "Tokyo"
    report = inventory(df, SPLIT)
    assert report["label"]["fraud"] == 1
    assert report["fraud_type_only_on_fraud"]
    assert report["consistency"]["city_outside_country"] == 1
    assert report["temporal_split"]["test"]["rows"] == 1
