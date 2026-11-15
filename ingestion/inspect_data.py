"""Inventaire et contrôle qualité du jeu de données de transactions bancaires.

Produit output/reports/inventory.json et affiche un résumé dans le terminal.
Usage : python ingestion/inspect_data.py [--csv data/raw/bank_fraud.csv]
"""
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_COLUMNS = [
    "transaction_id", "customer_id", "transaction_date", "transaction_time", "hour_of_day", "is_weekend",
    "is_night_transaction", "country", "city", "merchant_category", "payment_method", "device_type",
    "customer_age", "credit_score", "account_age_years", "account_balance", "transaction_amount",
    "num_prev_transactions", "transaction_freq_monthly", "distance_from_home_km", "time_since_last_txn_hrs",
    "is_international", "failed_attempts", "pin_changed_recently", "is_fraud", "fraud_type",
]
CATEGORICAL = ["country", "city", "merchant_category", "payment_method", "device_type"]
NUMERIC = ["customer_age", "credit_score", "account_age_years", "account_balance", "transaction_amount",
           "num_prev_transactions", "transaction_freq_monthly", "distance_from_home_km", "time_since_last_txn_hrs",
           "failed_attempts"]
CITY_COUNTRY = {
    "New York": "USA", "Los Angeles": "USA", "London": "UK", "Manchester": "UK", "Toronto": "Canada",
    "Vancouver": "Canada", "Paris": "France", "Lyon": "France", "Berlin": "Germany", "Munich": "Germany",
    "Mumbai": "India", "Delhi": "India", "Tokyo": "Japan", "Osaka": "Japan", "Sydney": "Australia",
    "Melbourne": "Australia", "São Paulo": "Brazil", "Rio": "Brazil", "Mexico City": "Mexico",
    "Guadalajara": "Mexico",
}


def load_settings():
    return yaml.safe_load((ROOT / "config" / "settings.yaml").read_text(encoding="utf-8"))


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def rate(df: pd.DataFrame, column: str) -> dict:
    grouped = df.groupby(column)["is_fraud"].agg(["count", "sum", "mean"]).sort_values("mean", ascending=False)
    return {str(k): {"rows": int(r["count"]), "fraud": int(r["sum"]), "fraud_rate_pct": round(100 * r["mean"], 2)}
            for k, r in grouped.iterrows()}


def inventory(df: pd.DataFrame, split: dict) -> dict:
    ts = pd.to_datetime(df["transaction_date"] + " " + df["transaction_time"], errors="coerce")
    hour = ts.dt.hour
    known_city = df["city"].map(CITY_COUNTRY)
    report = {
        "rows": len(df),
        "columns": list(df.columns),
        "schema_ok": list(df.columns) == EXPECTED_COLUMNS,
        "missing_values": {c: int(n) for c, n in df.isna().sum().items() if n},
        "duplicate_transaction_id": int(df["transaction_id"].duplicated().sum()),
        "customers": int(df["customer_id"].nunique()),
        "transactions_per_customer": {"mean": round(df["customer_id"].value_counts().mean(), 2),
                                      "max": int(df["customer_id"].value_counts().max())},
        "period": {"start": str(ts.min()), "end": str(ts.max()), "unparsable_timestamps": int(ts.isna().sum()),
                   "by_year": {str(y): int(n) for y, n in ts.dt.year.value_counts().sort_index().items()}},
        "label": {"fraud": int(df["is_fraud"].sum()), "legit": int((df["is_fraud"] == 0).sum()),
                  "fraud_rate_pct": round(100 * df["is_fraud"].mean(), 2)},
        "fraud_type": {str(k): int(v) for k, v in df["fraud_type"].value_counts().items()},
        "fraud_type_only_on_fraud": bool(((df["fraud_type"].notna()) == (df["is_fraud"] == 1)).all()),
        "consistency": {
            "hour_of_day_mismatch": int((hour != df["hour_of_day"]).sum()),
            "night_flag_mismatch": int((((hour >= 22) | (hour <= 6)).astype(int) != df["is_night_transaction"]).sum()),
            "weekend_flag_mismatch": int(((ts.dt.day_of_week >= 5).astype(int) != df["is_weekend"]).sum()),
            "city_outside_country": int((known_city.notna() & (known_city != df["country"])).sum()),
            "negative_amount": int((df["transaction_amount"] <= 0).sum()),
        },
        "categorical": {c: {"distinct": int(df[c].nunique()), "fraud_rate": rate(df, c)} for c in CATEGORICAL},
        "numeric": {c: {k: round(float(v), 2) for k, v in df[c].describe().items() if k != "count"} for c in NUMERIC},
        "binary_signals": {c: rate(df, c) for c in ["is_night_transaction", "is_international",
                                                    "pin_changed_recently", "failed_attempts", "is_weekend"]},
    }
    day = ts.dt.normalize()
    train = day <= split["train_end"]
    valid = (day > split["train_end"]) & (day <= split["validation_end"])
    test = day > split["validation_end"]
    report["temporal_split"] = {
        name: {"rows": int(mask.sum()), "fraud": int(df.loc[mask, "is_fraud"].sum()),
               "fraud_rate_pct": round(100 * df.loc[mask, "is_fraud"].mean(), 2)}
        for name, mask in (("train", train), ("validation", valid), ("test", test))
    }
    return report


def main():
    settings = load_settings()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", default=str(ROOT / settings["dataset"]["file"]))
    args = parser.parse_args()

    path = Path(args.csv)
    df = pd.read_csv(path)
    report = {"generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "source": {"file": path.name, "bytes": path.stat().st_size, "sha256": sha256(path),
                         "url": settings["dataset"]["source"], "license": settings["dataset"]["license"]}}
    report.update(inventory(df, settings["split"]))

    out = ROOT / "output" / "reports" / "inventory.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    c = report["consistency"]
    print(f"Fichier            : {path.name} ({report['source']['bytes'] / 1e6:.1f} Mo)")
    print(f"SHA-256            : {report['source']['sha256']}")
    print(f"Lignes / colonnes  : {report['rows']:,} / {len(report['columns'])} (schéma attendu : {report['schema_ok']})")
    print(f"Période            : {report['period']['start']} -> {report['period']['end']}")
    print(f"Clients distincts  : {report['customers']:,}")
    print(f"Fraudes            : {report['label']['fraud']:,} ({report['label']['fraud_rate_pct']} %)")
    print(f"Valeurs manquantes : {report['missing_values'] or 'aucune'}")
    print(f"Doublons d'id      : {report['duplicate_transaction_id']}")
    print(f"fraud_type renseigné uniquement pour les fraudes : {report['fraud_type_only_on_fraud']}")
    print(f"Incohérences       : heure={c['hour_of_day_mismatch']}, nuit={c['night_flag_mismatch']}, "
          f"week-end={c['weekend_flag_mismatch']}, ville hors du pays={c['city_outside_country']:,}")
    print("Découpage temporel :")
    for name, s in report["temporal_split"].items():
        print(f"  {name:<10} {s['rows']:>8,} transactions, {s['fraud']:>6,} fraudes ({s['fraud_rate_pct']} %)")
    print(f"Rapport écrit dans {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
