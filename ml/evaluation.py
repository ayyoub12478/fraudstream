"""Évaluation des modèles et des règles de référence sur le cluster Spark."""
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from metrics import BINS, average_precision, confusion

LABEL = "is_fraud"


def scored(model, df):
    """Probabilité de fraude p, étiquette y et colonnes utiles à l'analyse des erreurs."""
    return model.transform(df).select(F.col(LABEL).cast("double").alias("y"),
                                      vector_to_array("probability")[1].alias("p"),
                                      "fraud_type", "merchant_category")


def score_bins(scores_df):
    rows = (scores_df.groupBy(F.least(F.floor(F.col("p") * BINS), F.lit(BINS - 1)).cast("int").alias("b"))
            .agg(F.sum("y").alias("pos"), F.count("*").alias("n")).collect())
    return sorted((r["b"], int(r["pos"]), int(r["n"])) for r in rows)


def roc_auc(scores_df):
    evaluator = BinaryClassificationEvaluator(rawPredictionCol="p", labelCol="y", metricName="areaUnderROC")
    return round(evaluator.evaluate(scores_df), 4)


def evaluate(model, df):
    scores_df = scored(model, df).cache()
    bins = score_bins(scores_df)
    result = {"bins": bins, "pr_auc": average_precision(bins), "roc_auc": roc_auc(scores_df)}
    scores_df.unpersist()
    return result


def rule_metrics(df, condition):
    """Matrice de confusion d'une règle de référence exprimée comme condition Spark."""
    cells = (("tp", condition & (F.col(LABEL) == 1)), ("fp", condition & (F.col(LABEL) == 0)),
             ("fn", ~condition & (F.col(LABEL) == 1)), ("tn", ~condition & (F.col(LABEL) == 0)))
    row = df.agg(*[F.sum(F.when(expr, 1).otherwise(0)).alias(name) for name, expr in cells]).first()
    return confusion(*(int(row[k] or 0) for k in ("tp", "fp", "fn", "tn")))


def recall_by(scores_df, column, threshold):
    """Part des fraudes détectées pour chaque valeur d'une colonne (analyse des faux négatifs)."""
    rows = (scores_df.filter("y = 1").groupBy(column)
            .agg(F.count("*").alias("frauds"),
                 F.sum(F.when(F.col("p") >= threshold, 1).otherwise(0)).alias("detected"))
            .orderBy(column).collect())
    return [{column: r[column], "frauds": r["frauds"], "detected": r["detected"],
             "recall": round(r["detected"] / r["frauds"], 4)} for r in rows]
