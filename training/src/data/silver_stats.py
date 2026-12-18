"""Pure, standard-library metrics for selective binary silver suggestions."""

from math import sqrt
from statistics import NormalDist


_Z95 = NormalDist().inv_cdf(0.975)


def _wilson(successes: int, total: int) -> list[float] | None:
    if not total:
        return None
    proportion = successes / total
    z2 = _Z95 ** 2
    denominator = 1 + z2 / total
    center = (proportion + z2 / (2 * total)) / denominator
    margin = _Z95 * sqrt(proportion * (1 - proportion) / total
                         + z2 / (4 * total ** 2)) / denominator
    return [max(0.0, center - margin), min(1.0, center + margin)]


def summarize(pairs: list[tuple[int, str]]) -> dict:
    """Return JSON-compatible counts, rates, and 95% Wilson precision intervals.

    Uncertain suggestions count toward n but not the confusion matrix or accuracy.
    Negative precision is TN / (TN + FN), the correctness of negative suggestions.
    Interval keys end in ``_ci95`` and contain [lower, upper] or None.
    Every rate or interval with a zero denominator is None, including coverage
    for empty input. Invalid labels or suggestions raise ValueError.
    """
    tp = fp = tn = fn = 0
    for gold, suggestion in pairs:
        if type(gold) is not int or gold not in (0, 1):
            raise ValueError('gold must be an integer 0 or 1')
        if suggestion not in ('positive', 'negative', 'uncertain'):
            raise ValueError('suggestion must be positive, negative, or uncertain')
        if suggestion == 'positive':
            tp += gold
            fp += 1 - gold
        elif suggestion == 'negative':
            tn += 1 - gold
            fn += gold
    n = len(pairs)
    decided = tp + fp + tn + fn
    positives = tp + fp
    negatives = tn + fn
    return {
        'n': n,
        'decided': decided,
        'coverage': decided / n if n else None,
        'tp': tp,
        'fp': fp,
        'tn': tn,
        'fn': fn,
        'positive_precision': tp / positives if positives else None,
        'negative_precision': tn / negatives if negatives else None,
        'accuracy': (tp + tn) / decided if decided else None,
        'positive_precision_ci95': _wilson(tp, positives),
        'negative_precision_ci95': _wilson(tn, negatives),
    }
