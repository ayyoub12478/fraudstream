"""Jeux d'apprentissage : découpage temporel, échantillonnage et pondération des classes, références simples."""
from pyspark.sql import DataFrame, functions as F

from features import LABEL, WEIGHT

HISTORY_END = "2017-12-31"
TRAIN_END = "2018-12-31"
VALIDATION_END = "2019-06-30"
LEGIT_FRACTION = 0.05
SEED = 42


def temporal_split(features: DataFrame):
    """2017 sert seulement d'historique ; entraînement 2018, validation 1er semestre 2019, test 2e semestre 2019."""
    day = F.to_date("event_time")
    train = features.filter((day > HISTORY_END) & (day <= TRAIN_END))
    validation = features.filter((day > TRAIN_END) & (day <= VALIDATION_END))
    test = features.filter(day > VALIDATION_END)
    return train, validation, test


def training_sample(train: DataFrame) -> DataFrame:
    """Toutes les fraudes et 5 % des transactions légitimes, puis poids inverses des fréquences de l'échantillon."""
    sample = train.filter(F.col(LABEL) == 1).unionByName(
        train.filter(F.col(LABEL) == 0).sample(fraction=LEGIT_FRACTION, seed=SEED))
    total = sample.count()
    frauds = sample.filter(F.col(LABEL) == 1).count()
    positive = total / (2.0 * frauds)
    negative = total / (2.0 * (total - frauds))
    return sample.withColumn(WEIGHT, F.when(F.col(LABEL) == 1, positive).otherwise(negative))


def baselines():
    """Règles de référence, exprimées comme conditions Spark (« vrai » = alerte)."""
    return {
        "Tout légitime": F.lit(False),
        "Règle : achat en magasin à l'étranger": F.col("foreign") == 1,
        "Règle : à l'étranger et catégorie jamais utilisée par la carte":
            (F.col("foreign") == 1) & (F.col("new_mcc") == 1),
    }


def describe(name: str, df: DataFrame) -> dict:
    row = df.agg(F.count("*").alias("rows"), F.sum(LABEL).alias("fraud"),
                 F.min("event_time").alias("start"), F.max("event_time").alias("end")).first()
    return {"set": name, "rows": row["rows"], "fraud": int(row["fraud"] or 0),
            "fraud_rate_pct": round(100 * (row["fraud"] or 0) / max(row["rows"], 1), 3),
            "start": str(row["start"])[:10], "end": str(row["end"])[:10]}
