import json

import pandas as pd

from producer import load_events, to_event

COLUMNS = ["User", "Card", "Year", "Month", "Day", "Time", "Amount", "Use Chip", "Merchant Name", "Merchant City",
           "Merchant State", "Zip", "MCC", "Errors?", "Is Fraud?"]


def make_csv(tmp_path):
    rows = [
        [3, 1, 2019, 5, 2, "10:15", "$-80.00", "Chip Transaction", "123", "Rome", "Italy", None, 5411, "Bad PIN", "Yes"],
        [0, 0, 2018, 1, 1, "06:21", "$134.09", "Swipe Transaction", "456", "La Verne", "CA", "91750.0", 5300, None, "No"],
    ]
    path = tmp_path / "sample.csv"
    pd.DataFrame(rows, columns=COLUMNS).to_csv(path, index=False)
    return path


def test_events_are_sorted_and_get_stable_ids(tmp_path):
    events = load_events(make_csv(tmp_path))
    assert list(events["user_id"]) == [0, 3]
    assert list(events["transaction_id"]) == ["T000000000", "T000000001"]


def test_event_fields_are_typed(tmp_path):
    row = load_events(make_csv(tmp_path)).to_dict("records")[1]
    event = json.loads(json.dumps(to_event(row, "2026-12-16T10:00:00Z")))
    assert event["event_time"] == "2019-05-02T10:15:00"
    assert event["amount"] == -80.0 and event["is_fraud"] == 1
    assert event["merchant_state"] == "Italy" and event["errors"] == "Bad PIN" and event["zip"] is None


def test_period_filter(tmp_path):
    assert len(load_events(make_csv(tmp_path), start="2019-01-01")) == 1
