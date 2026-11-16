from metrics import at_threshold, average_precision, best_threshold, confusion

BINS = [(100, 0, 900), (600, 5, 60), (900, 50, 50)]


def test_confusion_metrics():
    m = confusion(tp=8, fp=2, fn=2, tn=88)
    assert m["precision"] == 0.8 and m["recall"] == 0.8 and m["f1"] == 0.8


def test_metrics_at_threshold():
    m = at_threshold(BINS, 0.5)
    assert (m["tp"], m["fp"], m["fn"], m["tn"]) == (55, 55, 0, 900)


def test_best_threshold_maximises_f1():
    threshold, metrics = best_threshold(BINS)
    assert threshold == 0.9
    assert metrics["precision"] == 1.0 and metrics["f1"] > at_threshold(BINS, 0.5)["f1"]


def test_average_precision_of_perfect_ranking_is_one():
    assert average_precision([(100, 0, 500), (900, 30, 30)]) == 1.0
