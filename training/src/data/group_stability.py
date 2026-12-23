"""Stage 7B held-out-group diagnostics, with no data loading or selection."""
import math
from statistics import mean

from training.src.data.assisted_comparison import sweep
from training.src.data.review_diagnostic import metrics


def _distribution(scores):
    ordered = sorted(scores)

    def percentile(q):
        position = (len(ordered) - 1) * q
        low = math.floor(position)
        high = math.ceil(position)
        return ordered[low] + (ordered[high] - ordered[low]) * (position - low)

    return dict(min=ordered[0], p10=percentile(.1), median=percentile(.5),
                p90=percentile(.9), max=ordered[-1], mean=mean(ordered))


def summarize(pairs, threshold):
    """Summarize unique labeled rows of one held-out development live.

    The caller owns row identity, deduplication, and split isolation; identical
    (label, score) values can legitimately describe distinct rows.
    Percentiles linearly interpolate at (n - 1) * q, including singleton groups.
    Sensitivity thresholds are clamped to [0, 1]. The oracle is descriptive only,
    never a selectable threshold or an independent evaluation.
    """
    if (isinstance(threshold, bool) or not isinstance(threshold, (int, float))
            or not math.isfinite(threshold) or not 0 <= threshold <= 1):
        raise ValueError('Invalid threshold')
    pairs = list(pairs)
    for label, score in pairs:
        if (type(label) is not int or label not in (0, 1)
                or isinstance(score, bool) or not isinstance(score, (int, float))
                or not math.isfinite(score) or not 0 <= score <= 1):
            raise ValueError('Invalid binary labels or probabilities')
    fixed = dict(threshold=threshold, **metrics(pairs, threshold))
    labels = [label for label, _ in pairs]
    scores = [score for _, score in pairs]
    tuned = sweep(labels, scores)['tuned']
    sensitivity = {}
    for name, offset in (('lower', -.05), ('upper', .05)):
        value = min(1., max(0., threshold + offset))
        sensitivity[name] = dict(threshold=value, f1=metrics(pairs, value)['f1'])
    return dict(
        fixed=fixed,
        oracle_only=dict(selectable=False, **tuned),
        distribution=dict(all=_distribution(scores),
                          positives=_distribution([s for y, s in pairs if y == 1]),
                          negatives=_distribution([s for y, s in pairs if y == 0])),
        brier=mean((score - label) ** 2 for label, score in pairs),
        predicted_positive_rate=sum(score >= threshold for score in scores) / len(pairs),
        true_positive_prevalence=sum(labels) / len(pairs),
        sensitivity=sensitivity,
    )
