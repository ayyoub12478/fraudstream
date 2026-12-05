"""Préparation des jeux d'apprentissage : découpage temporel, pondération des classes et références simples."""
from pyspark.sql import DataFrame, functions as F

from features import LABEL, WEIGHT

TRAIN_END = "2022-12-31"
VALIDATION_END = "2023-12-31"

def baselines():
    """Règles de référence, exprimées comme conditions Spark (« vrai » = alerte)."""
    repeated_failures = F.col("failed_attempts") >= 2
    night_international = (F.col("is_night_transaction") == 1) & (F.col("is_international") == 1)
    return {
        "Tout légitime": F.lit(False),
        "Règle : au moins 2 tentatives échouées": repeated_failures,
        "Règle : tentatives échouées, ou nuit et international": repeated_failures | night_international,
    }


def temporal_split(silver: DataFrame):
    """Entraînement 2020-2022, validation 2023, test 2024 : aucun mélange aléatoire."""
    day = F.to_date("event_time")
    train = silver.filter(day <= TRAIN_END)
    validation = silver.filter((day > TRAIN_END) & (day <= VALIDATION_END))
    test = silver.filter(day > VALIDATION_END)
    return train, validation, test


def with_class_weights(train: DataFrame) -> DataFrame:
    """Poids inverses des fréquences, calculés sur l'entraînement : chaque classe pèse autant au total."""
    total = train.count()
    frauds = train.filter(F.col(LABEL) == 1).count()
    positive = total / (2.0 * frauds)
    negative = total / (2.0 * (total - frauds))
    return train.withColumn(WEIGHT, F.when(F.col(LABEL) == 1, positive).otherwise(negative))


def describe(name: str, df: DataFrame) -> dict:
    row = df.agg(F.count("*").alias("rows"), F.sum(LABEL).alias("fraud"),
                 F.min("event_time").alias("start"), F.max("event_time").alias("end")).first()
    return {"set": name, "rows": row["rows"], "fraud": int(row["fraud"] or 0),
            "fraud_rate_pct": round(100 * (row["fraud"] or 0) / max(row["rows"], 1), 2),
            "start": str(row["start"])[:10], "end": str(row["end"])[:10]}
