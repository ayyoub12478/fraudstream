"""Producteur Kafka : rejoue les transactions par carte bancaire dans l'ordre chronologique.

Chaque transaction devient un événement JSON publié dans le topic card-transactions. La clé du message est
« user_id-card_id » : les transactions d'une même carte restent ordonnées dans une partition.
L'identifiant transaction_id est le rang de la transaction dans l'ordre chronologique : il est stable d'un rejeu à
l'autre, ce qui permet de repérer les doublons.

Exemples :
  python ingestion/producer.py --limit 1000
  python ingestion/producer.py --start 2019-12-01 --rate 200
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
RENAME = {"User": "user_id", "Card": "card_id", "Use Chip": "use_chip", "Merchant Name": "merchant_name",
          "Merchant City": "merchant_city", "Merchant State": "merchant_state", "Zip": "zip", "MCC": "mcc",
          "Errors?": "errors", "Is Fraud?": "is_fraud"}


def load_settings():
    return yaml.safe_load((ROOT / "config" / "settings.yaml").read_text(encoding="utf-8"))


def load_events(csv_path, start=None, end=None, limit=None) -> pd.DataFrame:
    """Lit le CSV, construit l'horodatage, trie par ordre chronologique et attribue un identifiant stable."""
    df = pd.read_csv(csv_path, dtype={"Merchant Name": str, "Zip": str, "Errors?": str})
    df["event_time"] = (pd.to_datetime(dict(year=df["Year"], month=df["Month"], day=df["Day"]))
                        + pd.to_timedelta(df["Time"] + ":00"))
    df = df.sort_values("event_time", kind="stable").reset_index(drop=True)
    df["transaction_id"] = "T" + df.index.astype(str).str.zfill(9)
    df["amount"] = df["Amount"].str.replace("$", "", regex=False).astype(float)
    df = df.rename(columns=RENAME)
    df["is_fraud"] = (df["is_fraud"] == "Yes").astype(int)
    if start:
        df = df[df["event_time"] >= pd.Timestamp(start)]
    if end:
        df = df[df["event_time"] < pd.Timestamp(end)]
    return df.head(limit) if limit else df


def to_event(row: dict, ingested_at: str) -> dict:
    def text(value):
        return None if pd.isna(value) else str(value)

    return {
        "transaction_id": row["transaction_id"], "user_id": int(row["user_id"]), "card_id": int(row["card_id"]),
        "event_time": row["event_time"].strftime("%Y-%m-%dT%H:%M:%S"), "amount": float(row["amount"]),
        "use_chip": row["use_chip"], "merchant_name": text(row["merchant_name"]),
        "merchant_city": text(row["merchant_city"]), "merchant_state": text(row["merchant_state"]),
        "zip": text(row["zip"]), "mcc": int(row["mcc"]), "errors": text(row["errors"]),
        "is_fraud": int(row["is_fraud"]), "ingested_at": ingested_at,
    }


def publish(events: pd.DataFrame, bootstrap: str, topic: str, rate: float) -> int:
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True,
                         "compression.type": "lz4", "linger.ms": 20})
    failures = []

    def on_delivery(err, msg):
        if err is not None:
            failures.append(str(err))

    sent, started = 0, time.monotonic()
    for row in events.to_dict("records"):
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        payload = json.dumps(to_event(row, now), ensure_ascii=False).encode("utf-8")
        key = f"{row['user_id']}-{row['card_id']}"
        while True:
            try:
                producer.produce(topic, key=key, value=payload, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.5)
        sent += 1
        producer.poll(0)
        if rate > 0:
            delay = sent / rate - (time.monotonic() - started)
            if delay > 0:
                time.sleep(delay)
        if sent % 500_000 == 0:
            print(f"  {sent:,} événements envoyés", flush=True)
    producer.flush(120)
    elapsed = time.monotonic() - started
    print(f"Publication terminée : {sent:,} événements en {elapsed:.1f} s "
          f"({sent / max(elapsed, 1e-9):,.0f} événements/s), échecs : {len(failures)}")
    return 1 if failures else 0


def main() -> int:
    settings = load_settings()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--csv", default=str(ROOT / settings["dataset"]["transactions"]))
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
    return publish(events, args.bootstrap, args.topic, args.rate)


if __name__ == "__main__":
    sys.exit(main())
