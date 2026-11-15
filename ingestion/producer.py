"""Producteur Kafka : rejoue le CSV de transactions dans l'ordre chronologique.

Chaque ligne devient un événement JSON publié dans le topic bank.transactions, avec customer_id comme clé
(les transactions d'un même client restent ordonnées dans une partition).

Exemples :
  python ingestion/producer.py --limit 1000
  python ingestion/producer.py --rate 200 --start 2024-12-01
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parents[1]
INT_COLUMNS = ["hour_of_day", "is_weekend", "is_night_transaction", "customer_age", "credit_score",
               "num_prev_transactions", "transaction_freq_monthly", "is_international", "failed_attempts",
               "pin_changed_recently", "is_fraud"]
FLOAT_COLUMNS = ["account_age_years", "account_balance", "transaction_amount", "distance_from_home_km",
                 "time_since_last_txn_hrs"]
TEXT_COLUMNS = ["transaction_id", "customer_id", "country", "city", "merchant_category", "payment_method",
                "device_type"]


def load_settings():
    return yaml.safe_load((ROOT / "config" / "settings.yaml").read_text(encoding="utf-8"))


def load_events(csv_path, start=None, end=None, limit=None) -> pd.DataFrame:
    """Lit le CSV, construit l'horodatage d'événement et trie par ordre chronologique."""
    df = pd.read_csv(csv_path)
    df["event_time"] = pd.to_datetime(df["transaction_date"] + " " + df["transaction_time"])
    if start:
        df = df[df["event_time"] >= pd.Timestamp(start)]
    if end:
        df = df[df["event_time"] < pd.Timestamp(end)]
    df = df.sort_values(["event_time", "transaction_id"], kind="stable")
    return df.head(limit) if limit else df


def to_event(row: dict, ingested_at: str) -> dict:
    event = {c: row[c] for c in TEXT_COLUMNS}
    event["event_time"] = row["event_time"].strftime("%Y-%m-%dT%H:%M:%S")
    event.update({c: int(row[c]) for c in INT_COLUMNS})
    event.update({c: float(row[c]) for c in FLOAT_COLUMNS})
    event["fraud_type"] = None if pd.isna(row["fraud_type"]) else row["fraud_type"]
    event["ingested_at"] = ingested_at
    return event


def publish(events: pd.DataFrame, bootstrap: str, topic: str, key_column: str, rate: float) -> int:
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 20,
    })
    failures = []

    def on_delivery(err, msg):
        if err is not None:
            failures.append(str(err))

    sent, started = 0, time.monotonic()
    for row in events.to_dict("records"):
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        payload = json.dumps(to_event(row, now), ensure_ascii=False).encode("utf-8")
        while True:
            try:
                producer.produce(topic, key=row[key_column], value=payload, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.5)
        sent += 1
        producer.poll(0)
        if rate > 0:
            delay = sent / rate - (time.monotonic() - started)
            if delay > 0:
                time.sleep(delay)
        if sent % 100_000 == 0:
            print(f"  {sent:,} événements envoyés", flush=True)
    producer.flush(60)
    elapsed = time.monotonic() - started
    print(f"Publication terminée : {sent:,} événements en {elapsed:.1f} s "
          f"({sent / max(elapsed, 1e-9):,.0f} événements/s), échecs : {len(failures)}")
    return 1 if failures else 0


def main() -> int:
    settings = load_settings()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--csv", default=str(ROOT / settings["dataset"]["file"]))
    parser.add_argument("--bootstrap", default=settings["kafka"]["bootstrap_servers"])
    parser.add_argument("--topic", default=settings["kafka"]["topic"])
    parser.add_argument("--limit", type=int, help="nombre maximal d'événements")
    parser.add_argument("--rate", type=float, default=0, help="événements par seconde (0 = sans limite)")
    parser.add_argument("--start", help="date de début incluse (AAAA-MM-JJ)")
    parser.add_argument("--end", help="date de fin exclue (AAAA-MM-JJ)")
    parser.add_argument("--dry-run", action="store_true", help="affiche trois événements sans publier")
    args = parser.parse_args()

    events = load_events(args.csv, args.start, args.end, args.limit)
    print(f"{len(events):,} événements à publier vers {args.topic} "
          f"({events['event_time'].min()} -> {events['event_time'].max()})")
    if args.dry_run:
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        for row in events.head(3).to_dict("records"):
            print(json.dumps(to_event(row, now), ensure_ascii=False))
        return 0
    return publish(events, args.bootstrap, args.topic, settings["kafka"]["key_column"], args.rate)


if __name__ == "__main__":
    sys.exit(main())
