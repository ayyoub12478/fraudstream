"""Inventaire et contrôle qualité des transactions par carte bancaire (IBM).

Produit output/reports/inventory.json et affiche un résumé dans le terminal.
Usage : python ingestion/inspect_data.py
"""
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml

from producer import load_events

ROOT = Path(__file__).resolve().parents[1]
ERRORS = ["Insufficient Balance", "Bad PIN", "Technical Glitch", "Bad Card Number", "Bad Expiration", "Bad CVV",
          "Bad Zipcode"]


def load_settings():
    return yaml.safe_load((ROOT / "config" / "settings.yaml").read_text(encoding="utf-8"))


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def rate(df, column, top=None):
    grouped = df.groupby(column)["is_fraud"].agg(["count", "sum", "mean"]).sort_values("mean", ascending=False)
    if top:
        grouped = grouped[grouped["count"] >= 5000].head(top)
    return {str(k): {"rows": int(r["count"]), "fraud": int(r["sum"]), "fraud_rate_pct": round(100 * r["mean"], 3)}
            for k, r in grouped.iterrows()}


def inventory(df, users, split):
    users = users.assign(user_id=range(len(users)))[["user_id", "State"]]
    df = df.merge(users, on="user_id", how="left")
    online = df["merchant_city"] == "ONLINE"
    foreign = df["merchant_state"].str.len() > 2
    df["channel"] = "magasin, état du client"
    df.loc[online, "channel"] = "en ligne"
    df.loc[~online & (df["merchant_state"] != df["State"]), "channel"] = "magasin, autre état"
    df.loc[foreign, "channel"] = "magasin, étranger"
    for error in ERRORS:
        df[error] = df["errors"].fillna("").str.contains(error, regex=False).astype(int)
    day = df["event_time"].dt.normalize()
    sets = {
        "history": day <= split["history_end"],
        "train": (day > split["history_end"]) & (day <= split["train_end"]),
        "validation": (day > split["train_end"]) & (day <= split["validation_end"]),
        "test": day > split["validation_end"],
    }
    return {
        "rows": len(df),
        "users": int(df["user_id"].nunique()),
        "cards": int(df.groupby(["user_id", "card_id"]).ngroups),
        "period": {"start": str(df["event_time"].min()), "end": str(df["event_time"].max())},
        "missing_values": {c: int(n) for c, n in df[["merchant_state", "zip", "errors"]].isna().sum().items()},
        "duplicate_transaction_id": int(df["transaction_id"].duplicated().sum()),
        "label": {"fraud": int(df["is_fraud"].sum()), "legit": int((df["is_fraud"] == 0).sum()),
                  "fraud_rate_pct": round(100 * df["is_fraud"].mean(), 3)},
        "refunds": int((df["amount"] < 0).sum()),
        "amount": {k: round(float(v), 2) for k, v in df["amount"].describe().items() if k != "count"},
        "by_channel": rate(df, "channel"),
        "by_use_chip": rate(df, "use_chip"),
        "by_error": {e: {"rows": int(df[e].sum()), "fraud_rate_pct": round(100 * df.loc[df[e] == 1, "is_fraud"].mean(), 3)}
                     for e in ERRORS},
        "top_mcc": rate(df, "mcc", top=8),
        "split": {name: {"rows": int(mask.sum()), "fraud": int(df.loc[mask, "is_fraud"].sum()),
                         "fraud_rate_pct": round(100 * df.loc[mask, "is_fraud"].mean(), 3)}
                  for name, mask in sets.items()},
    }


def main():
    settings = load_settings()
    data = settings["dataset"]
    path = ROOT / data["transactions"]
    df = load_events(path)
    users = pd.read_csv(ROOT / data["users"])
    report = {"generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "source": {"file": path.name, "bytes": path.stat().st_size, "sha256": sha256(path),
                         "url": data["source"], "license": data["license"],
                         "users_file_rows": len(users), "cards_file_rows": len(pd.read_csv(ROOT / data["cards"]))}}
    report.update(inventory(df, users, settings["split"]))

    out = ROOT / "output" / "reports" / "inventory.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    print(f"Fichier              : {path.name} ({report['source']['bytes'] / 1e6:.0f} Mo), SHA-256 {report['source']['sha256'][:16]}…")
    print(f"Transactions         : {report['rows']:,} de {report['period']['start'][:10]} à {report['period']['end'][:10]}")
    print(f"Clients / cartes     : {report['users']:,} / {report['cards']:,}")
    print(f"Fraudes              : {report['label']['fraud']:,} ({report['label']['fraud_rate_pct']} %)")
    print(f"Doublons d'id        : {report['duplicate_transaction_id']} ; remboursements (montant < 0) : {report['refunds']:,}")
    print("Taux de fraude par canal :")
    for name, s in report["by_channel"].items():
        print(f"  {name:<26} {s['rows']:>10,} transactions  {s['fraud']:>6,} fraudes  {s['fraud_rate_pct']:>7} %")
    print("Découpage temporel :")
    for name, s in report["split"].items():
        print(f"  {name:<11} {s['rows']:>10,} transactions  {s['fraud']:>6,} fraudes  ({s['fraud_rate_pct']} %)")
    print(f"Rapport écrit dans {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
