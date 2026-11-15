"""Variables explicatives et étapes de préparation du pipeline Spark ML.

Seules les informations connues au moment de la transaction sont utilisées. Sont exclues : la cible is_fraud,
fraud_type (connu seulement après enquête), les identifiants et la ville (incohérente avec le pays dans la source).
"""
from pyspark.ml.feature import OneHotEncoder, SQLTransformer, StandardScaler, StringIndexer, VectorAssembler

LABEL = "is_fraud"
WEIGHT = "class_weight"
CATEGORICAL = ["merchant_category", "payment_method", "device_type", "country"]
NUMERIC = [
    "customer_age", "credit_score", "account_age_years", "num_prev_transactions", "transaction_freq_monthly",
    "distance_from_home_km", "time_since_last_txn_hrs", "failed_attempts", "hour_of_day", "is_weekend",
    "is_night_transaction", "is_international", "pin_changed_recently",
]
DERIVED = ["log_amount", "log_balance", "amount_to_balance", "repeated_failures", "night_international",
           "recent_pin_change_and_failures"]

DERIVED_SQL = """
SELECT *,
       LOG1P(transaction_amount) AS log_amount,
       LOG1P(account_balance) AS log_balance,
       transaction_amount / (account_balance + 1) AS amount_to_balance,
       CAST(failed_attempts >= 2 AS INT) AS repeated_failures,
       is_night_transaction * is_international AS night_international,
       CAST(pin_changed_recently = 1 AND failed_attempts >= 1 AS INT) AS recent_pin_change_and_failures
FROM __THIS__
"""


def preparation_stages(scale: bool):
    """Étapes apprises sur l'entraînement uniquement ; scale=True ajoute une standardisation (régression logistique)."""
    indexed = [f"{c}_idx" for c in CATEGORICAL]
    encoded = [f"{c}_vec" for c in CATEGORICAL]
    stages = [
        SQLTransformer(statement=DERIVED_SQL),
        StringIndexer(inputCols=CATEGORICAL, outputCols=indexed, handleInvalid="keep", stringOrderType="alphabetAsc"),
        OneHotEncoder(inputCols=indexed, outputCols=encoded, handleInvalid="keep"),
        VectorAssembler(inputCols=encoded + NUMERIC + DERIVED, outputCol="features_raw" if scale else "features",
                        handleInvalid="keep"),
    ]
    if scale:
        stages.append(StandardScaler(inputCol="features_raw", outputCol="features", withMean=False, withStd=True))
    return stages


def feature_names(prepared_df, column="features"):
    """Noms des composantes du vecteur de variables, lus dans les métadonnées de VectorAssembler."""
    name = "features_raw" if "features_raw" in prepared_df.columns else column
    attributes = prepared_df.schema[name].metadata["ml_attr"]["attrs"]
    names = {a["idx"]: a["name"] for group in attributes.values() for a in group}
    return [names[i] for i in sorted(names)]
