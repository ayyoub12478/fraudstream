"""Métriques de la classe fraude calculées à partir d'effectifs par tranche de probabilité.

Une tranche est un triplet (indice, fraudes, total) ; avec 1 000 tranches de largeur 0,001, ces effectifs
suffisent pour toutes les métriques à seuil et pour l'aire sous la courbe précision-rappel.
"""
BINS = 1000


def confusion(tp, fp, fn, tn):
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": round(precision, 4), "recall": round(recall, 4),
            "f1": round(f1, 4)}


def at_threshold(bins, threshold):
    """Métriques en déclarant « fraude » toute transaction dont la probabilité est supérieure ou égale au seuil."""
    first = int(round(threshold * BINS))
    positives = sum(pos for _, pos, _ in bins)
    negatives = sum(n - pos for _, pos, n in bins)
    tp = sum(pos for b, pos, _ in bins if b >= first)
    fp = sum(n - pos for b, pos, n in bins if b >= first)
    return confusion(tp, fp, positives - tp, negatives - fp)


def best_threshold(bins):
    """Seuil qui maximise le F1 de la classe fraude."""
    best = (0.5, at_threshold(bins, 0.5))
    for b, _, _ in bins:
        metrics = at_threshold(bins, b / BINS)
        if metrics["f1"] > best[1]["f1"]:
            best = (b / BINS, metrics)
    return best


def average_precision(bins):
    """Aire sous la courbe précision-rappel, en parcourant les seuils du plus haut au plus bas."""
    positives = sum(pos for _, pos, _ in bins)
    tp = fp = 0
    area, previous_recall = 0.0, 0.0
    for _, pos, n in sorted(bins, reverse=True):
        tp += pos
        fp += n - pos
        recall = tp / positives if positives else 0.0
        area += (recall - previous_recall) * (tp / (tp + fp))
        previous_recall = recall
    return round(area, 4)


def pr_curve(bins, points=60):
    curve = [(b / BINS, at_threshold(bins, b / BINS)) for b, _, _ in bins]
    step = max(1, len(curve) // points)
    return [{"threshold": t, "precision": m["precision"], "recall": m["recall"]} for t, m in curve[::step]]
