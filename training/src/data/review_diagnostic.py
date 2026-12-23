"""Train-pool diagnostic only. No independent evaluation or model export."""
import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
import math
from pathlib import Path

from training.src.data.active_review import _human_decisions
from training.src.data.review import load_release


TRAIN = ('live_001', 'live_002', 'live_005', 'live_006', 'live_007')
MODELS = ('M0', 'M1', 'M1_balanced')


def metrics(pairs, threshold=.5):
    """Positive-class metrics; AP includes all tied scores in one step."""
    if not 0 <= threshold <= 1:
        raise ValueError('Invalid threshold')
    if not pairs or any(y not in (0, 1) or not math.isfinite(s) or not 0 <= s <= 1 for y, s in pairs):
        raise ValueError('Invalid binary labels or probabilities')
    cells = Counter((y, s >= threshold) for y, s in pairs)
    tp, fp, tn, fn = cells[1, True], cells[0, True], cells[0, False], cells[1, False]
    if not tp + fn or not tn + fp:
        raise ValueError('Each diagnostic group must contain both classes')
    bins = defaultdict(Counter)
    for label, score in pairs:
        bins[score][label] += 1
    hits = total = 0
    ap = 0.0
    for score in sorted(bins, reverse=True):
        group = bins[score]
        hits += group[1]
        total += group[0] + group[1]
        ap += group[1] * hits / total / (tp + fn)
    return dict(tp=tp, fp=fp, tn=tn, fn=fn, precision=tp / max(1, tp + fp),
                recall=tp / (tp + fn), f1=2 * tp / (2 * tp + fp + fn), ap=ap)


def diagnose(root, predict, models=MODELS):
    root = root.resolve()
    packets = load_release(root)
    decisions = _human_decisions(root, packets)
    groups = {}
    skipped = 0
    for live in TRAIN:
        rows = []
        for row in packets[live]['rows']:
            idx = row['segment_idx']
            if idx not in decisions[live]:
                continue
            label = decisions[live][idx]['decision']
            if label == 'uncertain':
                skipped += 1
                continue
            if label not in ('positive', 'negative') or idx in packets[live]['quarantined_segment_indices']:
                raise ValueError('Invalid training decision')
            rows.append((idx, row['text'], int(label == 'positive')))
        if {y for _, _, y in rows} != {0, 1}:
            raise ValueError(f'Need two classes in {live}')
        groups[live] = rows
    folds = {}
    pooled = {name: [] for name in models}
    for live, held in groups.items():
        fit = [r for other in TRAIN if other != live for r in groups[other]]
        outputs = predict([t for _, t, _ in fit], [y for _, _, y in fit], [t for _, t, _ in held])
        if set(outputs) != set(models):
            raise ValueError('Missing diagnostic model')
        folds[live] = {'fit_n': len(fit), 'scored_n': len(held), 'metrics': {}}
        for name in models:
            pairs = list(zip([y for _, _, y in held], outputs[name], strict=True))
            folds[live]['metrics'][name] = metrics(pairs)
            pooled[name].extend(pairs)
    summary = {}
    for name in models:
        scores = [fold['metrics'][name]['f1'] for fold in folds.values()]
        summary[name] = dict(metrics(pooled[name]), mean_live_f1=sum(scores) / len(scores))
    return dict(scope='adaptive_train_pool_only', training_eligible=False, independent_evaluation=False,
                event_scoring_eligible=False, threshold=.5, skipped_uncertain=skipped,
                input_sha256=sha256(json.dumps(groups, sort_keys=True).encode()).hexdigest(),
                folds=folds, summary=summary)


if __name__ == '__main__':
    from training.src.data.diagnostic_models import predict
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args()
    print(json.dumps(diagnose(args.data_dir, predict), indent=2, allow_nan=False))
