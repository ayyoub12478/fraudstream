"""Entraînement, comparaison, réglage et sauvegarde du modèle de détection de fraude.

1. Découpage temporel de la couche silver et pondération des classes sur l'entraînement.
2. Références simples, puis comparaison de trois techniques : régression logistique, Random Forest, GBT.
3. Réglage de la meilleure technique (PR-AUC de validation) et choix du seuil de décision sur la validation.
4. Évaluation unique sur le test, sauvegarde du PipelineModel dans HDFS, puis rechargement pour vérification.

Soumission : spark-submit --master spark://spark-master:7077 /opt/fraudstream/ml/train.py
"""
import argparse
import json
import time
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from dataset import baselines, describe, temporal_split, with_class_weights
from evaluation import evaluate, recall_by, rule_metrics, scored
from features import CATEGORICAL, DERIVED, LABEL, NUMERIC, WEIGHT, feature_names, preparation_stages
from metrics import at_threshold, best_threshold, pr_curve

HDFS = "hdfs://namenode:8020/fraudstream"
SEED = 42
NAMES = {"lr": "Régression logistique", "rf": "Random Forest", "gbt": "GBT"}
DEFAULTS = {"lr": {"regParam": 0.0}, "rf": {"numTrees": 50, "maxDepth": 8}, "gbt": {"maxIter": 50, "maxDepth": 5}}
GRIDS = {
    "lr": [{"regParam": r, "elasticNetParam": e} for r in (0.0, 0.001, 0.01, 0.1) for e in (0.0, 0.5)],
    "rf": [{"numTrees": n, "maxDepth": d, "minInstancesPerNode": m}
           for n in (50, 100) for d in (8, 12) for m in (1, 20)],
    "gbt": [{"maxIter": i, "maxDepth": d, "stepSize": s} for i in (50, 100) for d in (4, 6) for s in (0.05, 0.1)],
}


def log(message):
    print(f"[ml] {message}", flush=True)


def build_pipeline(kind, params):
    common = {"featuresCol": "features", "labelCol": LABEL, "weightCol": WEIGHT}
    if kind == "lr":
        classifier = LogisticRegression(maxIter=100, family="binomial", **common, **params)
    elif kind == "rf":
        classifier = RandomForestClassifier(seed=SEED, **common, **params)
    else:
        classifier = GBTClassifier(seed=SEED, **common, **params)
    return Pipeline(stages=preparation_stages(scale=kind == "lr") + [classifier])


def fit(kind, params, train):
    start = time.time()
    model = build_pipeline(kind, params).fit(train)
    return model, round(time.time() - start, 1)


def importances(model, sample, top=12):
    names = feature_names(model.transform(sample))
    last = model.stages[-1]
    if hasattr(last, "featureImportances"):
        values = last.featureImportances.toArray()
    else:
        values = [abs(v) for v in last.coefficients.toArray()]
    ranked = sorted(zip(names, values), key=lambda x: -x[1])[:top]
    return [{"feature": n, "importance": round(float(v), 4)} for n, v in ranked]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=f"{HDFS}/silver/transactions")
    parser.add_argument("--model", default=f"{HDFS}/models/fraud_v1")
    parser.add_argument("--bronze", default=f"{HDFS}/bronze/transactions")
    parser.add_argument("--max-configs", type=int, default=8)
    parser.add_argument("--sample", type=float, default=1.0, help="fraction des données, pour un essai rapide")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("fraudstream-ml").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    silver = spark.read.parquet(args.input)
    if args.sample < 1.0:
        silver = silver.sample(fraction=args.sample, seed=SEED)
    train, validation, test = temporal_split(silver)
    train = with_class_weights(train).persist(StorageLevel.MEMORY_AND_DISK)
    validation = validation.persist(StorageLevel.MEMORY_AND_DISK)
    report = {"sets": [describe("train", train), describe("validation", validation), describe("test", test)]}
    for s in report["sets"]:
        log(f"{s['set']:<10} {s['start']} -> {s['end']} : {s['rows']:,} transactions, {s['fraud']:,} fraudes "
            f"({s['fraud_rate_pct']} %)")

    log("Références simples (validation)")
    report["baselines_validation"] = {}
    for name, condition in baselines().items():
        m = rule_metrics(validation, condition)
        report["baselines_validation"][name] = m
        log(f"  {name:<55} précision={m['precision']:.4f} rappel={m['recall']:.4f} F1={m['f1']:.4f}")

    log("Comparaison des trois techniques (entraînement 2020-2022, validation 2023)")
    report["comparison"] = {}
    for kind in ("lr", "rf", "gbt"):
        model, seconds = fit(kind, DEFAULTS[kind], train)
        result = evaluate(model, validation)
        threshold, at_best = best_threshold(result["bins"])
        report["comparison"][kind] = {
            "name": NAMES[kind], "params": DEFAULTS[kind], "train_seconds": seconds, "pr_auc": result["pr_auc"],
            "roc_auc": result["roc_auc"], "at_0_5": at_threshold(result["bins"], 0.5), "best_threshold": threshold,
            "at_best": at_best, "pr_curve": pr_curve(result["bins"])}
        log(f"  {NAMES[kind]:<22} PR-AUC={result['pr_auc']:.4f} ROC-AUC={result['roc_auc']:.4f} "
            f"F1(seuil {threshold:.3f})={at_best['f1']:.4f} entraînement={seconds} s")

    chosen = max(report["comparison"], key=lambda k: report["comparison"][k]["pr_auc"])
    log(f"Technique retenue pour le réglage : {NAMES[chosen]}")
    report["chosen"] = chosen
    report["tuning"] = []
    best = None
    for params in GRIDS[chosen][:args.max_configs]:
        model, seconds = fit(chosen, params, train)
        result = evaluate(model, validation)
        threshold, at_best = best_threshold(result["bins"])
        entry = {"params": params, "pr_auc": result["pr_auc"], "roc_auc": result["roc_auc"],
                 "threshold": threshold, "f1": at_best["f1"], "train_seconds": seconds}
        report["tuning"].append(entry)
        log(f"  {json.dumps(params)} PR-AUC={result['pr_auc']:.4f} F1={at_best['f1']:.4f} ({seconds} s)")
        if best is None or entry["pr_auc"] > best[1]["pr_auc"]:
            best = (model, entry)
    model, best_entry = best
    threshold = best_entry["threshold"]
    log(f"Configuration retenue : {json.dumps(best_entry['params'])}, seuil {threshold:.3f}")

    log("Évaluation finale sur le test (2024), vu une seule fois")
    final = evaluate(model, test)
    test_scores = scored(model, test).cache()
    report["test"] = {"pr_auc": final["pr_auc"], "roc_auc": final["roc_auc"],
                      "at_threshold": at_threshold(final["bins"], threshold),
                      "pr_curve": pr_curve(final["bins"]),
                      "recall_by_fraud_type": recall_by(test_scores, "fraud_type", threshold),
                      "recall_by_category": recall_by(test_scores, "merchant_category", threshold)}
    report["baselines_test"] = {name: rule_metrics(test, c) for name, c in baselines().items()}
    test_scores.unpersist()
    t = report["test"]["at_threshold"]
    log(f"  PR-AUC={final['pr_auc']:.4f} ROC-AUC={final['roc_auc']:.4f} précision={t['precision']:.4f} "
        f"rappel={t['recall']:.4f} F1={t['f1']:.4f}")
    log(f"  Matrice de confusion : VP={t['tp']:,} FP={t['fp']:,} FN={t['fn']:,} VN={t['tn']:,}")
    report["importances"] = importances(model, validation.limit(5))
    for item in report["importances"]:
        log(f"  importance {item['feature']:<38} {item['importance']:.4f}")

    model.write().overwrite().save(args.model)
    metadata = {"model": "fraud_v1", "technique": NAMES[chosen], "params": best_entry["params"],
                "threshold": threshold, "trained_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "spark_version": spark.version, "label": LABEL, "categorical": CATEGORICAL, "numeric": NUMERIC,
                "derived": DERIVED, "excluded": ["is_fraud", "fraud_type", "transaction_id", "customer_id", "city"],
                "split": {"train": "2020-01-01..2022-12-31", "validation": "2023", "test": "2024"},
                "test": report["test"]["at_threshold"], "test_pr_auc": final["pr_auc"]}
    spark.createDataFrame([(json.dumps(metadata),)], ["json"]).coalesce(1).write.mode("overwrite").text(
        args.model + "_meta")
    spark.createDataFrame([(json.dumps(report, ensure_ascii=False),)], ["json"]).coalesce(1).write.mode(
        "overwrite").text(args.model + "_report")
    log(f"Modèle enregistré : {args.model} (métadonnées : {args.model}_meta)")

    log("Vérification : rechargement du modèle et prédiction sur des événements bruts de la couche bronze")
    reloaded = PipelineModel.load(args.model)
    raw = spark.read.parquet(args.bronze).filter("event_month = '2024-12'").limit(5)
    (reloaded.transform(raw)
     .select("transaction_id", "merchant_category", "transaction_amount", "failed_attempts",
             F.round(vector_to_array("probability")[1], 4).alias("fraud_probability"))
     .withColumn("alert", F.col("fraud_probability") >= threshold)
     .show(truncate=False))
    print("ML_REPORT_JSON=" + json.dumps(report, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
