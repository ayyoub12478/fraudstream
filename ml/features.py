"""Variables du modèle : profil client et carte, canal, erreurs et comportement de la carte.

Les variables de comportement comparent chaque transaction à l'historique de sa carte :
  - new_mcc : catégorie de commerçant jamais utilisée auparavant par la carte ;
  - new_merchant_state : achat en magasin dans un état (ou pays) jamais visité auparavant avec la carte ;
  - amount_ratio : montant rapporté au montant moyen des transactions précédentes de la carte.
En batch, elles sont calculées avec des fenêtres Spark sur tout l'historique antérieur à la transaction. En
streaming, elles sont calculées par jointure avec un instantané des profils de carte (même définition).
"""
from pyspark.ml.feature import OneHotEncoder, SQLTransformer, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, Window, functions as F

LABEL = "is_fraud"
WEIGHT = "class_weight"
CATEGORICAL = ["use_chip", "card_type", "card_brand", "mcc"]
NUMERIC = [
    "online", "foreign", "out_of_state", "is_refund", "hour_of_day", "has_error", "err_insufficient_balance",
    "err_bad_pin", "err_technical_glitch", "err_bad_card_number", "err_bad_expiration", "err_bad_cvv",
    "err_bad_zipcode", "age", "fico_score", "num_cards", "has_chip", "card_on_dark_web", "years_since_pin_change",
    "account_age_years", "new_mcc", "new_merchant_state",
]
DERIVED = ["log_amount", "log_amount_ratio", "log_income", "debt_to_income", "log_credit_limit",
           "new_mcc_out_of_state"]

DERIVED_SQL = """
SELECT *,
       LOG1P(ABS(amount)) AS log_amount,
       LOG1P(amount_ratio) AS log_amount_ratio,
       LOG1P(yearly_income) AS log_income,
       total_debt / (yearly_income + 1) AS debt_to_income,
       LOG1P(credit_limit) AS log_credit_limit,
       new_mcc * out_of_state AS new_mcc_out_of_state
FROM __THIS__
"""


def history_features(silver: DataFrame) -> DataFrame:
    """Variables de comportement calculées sur l'historique antérieur de chaque carte (fenêtres Spark)."""
    card = Window.partitionBy("user_id", "card_id").orderBy("event_time", "transaction_id")
    before = card.rowsBetween(Window.unboundedPreceding, -1)
    by_mcc = Window.partitionBy("user_id", "card_id", "mcc").orderBy("event_time", "transaction_id")
    by_state = Window.partitionBy("user_id", "card_id", "merchant_state").orderBy("event_time", "transaction_id")
    prior_avg = F.avg(F.abs("amount")).over(before)
    return (silver
            .withColumn("amount_ratio", F.abs("amount") / (F.coalesce(prior_avg, F.abs("amount")) + 1))
            .withColumn("new_mcc", (F.row_number().over(by_mcc) == 1).cast("int"))
            .withColumn("new_merchant_state",
                        ((F.col("online") == 0) & (F.row_number().over(by_state) == 1)).cast("int")))


def card_profiles(silver: DataFrame):
    """Instantané des profils de carte utilisé par le streaming : montant moyen, catégories et états connus."""
    amounts = (silver.groupBy("user_id", "card_id")
               .agg(F.avg(F.abs("amount")).alias("profile_avg_amount"), F.count("*").alias("profile_transactions")))
    known_mcc = silver.select("user_id", "card_id", "mcc").distinct().withColumn("known_mcc", F.lit(1))
    known_state = (silver.filter("online = 0").select("user_id", "card_id", "merchant_state").distinct()
                   .withColumn("known_state", F.lit(1)))
    return amounts, known_mcc, known_state


def stream_features(events: DataFrame, amounts: DataFrame, known_mcc: DataFrame, known_state: DataFrame) -> DataFrame:
    """Mêmes variables de comportement que history_features, par jointure avec l'instantané des profils."""
    df = (events.join(F.broadcast(amounts), ["user_id", "card_id"], "left")
          .join(F.broadcast(known_mcc), ["user_id", "card_id", "mcc"], "left")
          .join(F.broadcast(known_state), ["user_id", "card_id", "merchant_state"], "left"))
    return (df.withColumn("amount_ratio", F.abs("amount") / (F.coalesce("profile_avg_amount", F.abs("amount")) + 1))
              .withColumn("new_mcc", F.col("known_mcc").isNull().cast("int"))
              .withColumn("new_merchant_state", ((F.col("online") == 0) & F.col("known_state").isNull()).cast("int"))
              .drop("profile_avg_amount", "profile_transactions", "known_mcc", "known_state"))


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
