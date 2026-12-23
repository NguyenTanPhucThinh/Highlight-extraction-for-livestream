"""Read-only consistency checks for real M3 development reports, not test data."""
import json
import math
from pathlib import Path
import sys

from training.src.data.m3_experiment import REVISION
from training.src.data.m3_inputs import INPUT_SHA256, VALIDATION_SHA256


def require(ok, message):
    if not ok:
        raise ValueError(message)


def check(report, variant):
    require(variant in ('head', 'last', 'full', 'full-balanced'), 'Unknown variant')
    expected = dict(scope='assisted_validation', checkpoint_revision=REVISION,
                    train_n=89, val_n=211, train_hash=INPUT_SHA256, validation_hash=VALIDATION_SHA256,
                    mode=variant.split('-')[0], balanced=variant.endswith('-balanced'), seed=363,
                    finite_scores=211, independent_evaluation=False, training_eligible=False)
    require(all(report[k] == v for k, v in expected.items()), 'Incorrect split or configuration')
    history = report['history']
    require(3 <= len(history) <= 5, 'Invalid run length')
    best = 0
    for i, h in enumerate(history):
        require(h['epoch'] == i + 1 and all(math.isfinite(h[k]) and h[k] >= 0
                for k in ('train_loss', 'val_loss')), 'Invalid loss history')
        if h['val_loss'] < history[best]['val_loss']:
            best = i
        if i - best == 2:
            require(i == len(history) - 1, 'Trained beyond patience')
    require(best + 1 == report['best_epoch'] and (len(history) == 5 or len(history) == best + 3),
            'Wrong early stop or best epoch')
    v = report['validation']
    grid = v['grid']
    require(len(grid) == 19 and v['default'] == grid[9], 'Wrong grid')
    prev_tp, prev_fp = 50, 161
    for i, row in enumerate(grid, 1):
        tp, fp = row['tp'], row['fp']
        require(row['threshold'] == i / 20 and 0 <= tp <= prev_tp and 0 <= fp <= prev_fp
                and row['tn'] == 161 - fp and row['fn'] == 50 - tp, 'Invalid confusion matrix')
        require(row['precision'] == tp / max(1, tp + fp) and row['recall'] == tp / 50
                and row['f1'] == 2 * tp / (50 + tp + fp) and 0 <= row['ap'] == grid[0]['ap'] <= 1,
                'Inconsistent metrics')
        prev_tp, prev_fp = tp, fp
    chosen = max(grid, key=lambda x: (x['f1'], x['precision'], -abs(round(x['threshold']*20)-10), x['threshold']))
    require(chosen == v['tuned'], 'Incorrect selected threshold')
    return chosen


if __name__ == '__main__':
    if not sys.argv[1:]:
        raise SystemExit('Supply variant names: head last full full-balanced')
    for name in sys.argv[1:]:
        path = Path('data/Data_reports') / f'm3-phobert-{name}-v1.json'
        result = check(json.loads(path.read_bytes()), name)
        print(name, '19/19 PASS', result)
