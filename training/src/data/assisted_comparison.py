"""Option A: development-only threshold sweep. Never evaluate the final test live."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import unicodedata

from training.src.data.active_review import _human_decisions
from training.src.data.diagnostic_models import predict
from training.src.data.m2_diagnostic import logistic
from training.src.data.review import load_release
from training.src.data.review_diagnostic import TRAIN, metrics


def sweep(labels, scores):
    pairs = list(zip(labels, scores, strict=True))
    grid = [dict(threshold=i / 20, **metrics(pairs, i / 20)) for i in range(1, 20)]
    best = max(grid, key=lambda r: (r['f1'], r['precision'],
                                   -abs(round(20 * r['threshold']) - 10), r['threshold']))
    return dict(default=grid[9], tuned=best, grid=grid)


def train_rows(root):
    root = Path(root).resolve()
    packets = load_release(root)
    decisions = _human_decisions(root, packets)
    groups = {}
    for live in TRAIN:
        rows = []
        for row in packets[live]['rows']:
            idx = row['segment_idx']
            label = decisions[live].get(idx, {}).get('decision')
            if label in ('positive', 'negative'):
                rows.append((idx, row['text'], int(label == 'positive')))
        groups[live] = rows
    return groups


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def compare(groups, validation, encoder):
    if set(groups) != set(TRAIN) or set(TRAIN) & {'live_003', 'live_004'}:
        raise ValueError('Invalid split')
    rows = [r for live in TRAIN for r in groups[live]]
    texts = [text for _, text, _ in rows]
    labels = [y for _, _, y in rows]
    query = [text for _, text, _ in validation]
    truth = [y for _, _, y in validation]
    def normalize(text):
        return re.sub(r'\W+', '', unicodedata.normalize('NFKC', text.casefold()))

    if set(map(normalize, texts)) & set(map(normalize, query)):
        raise ValueError('Duplicate text across split')
    if set(truth) != {0, 1} or len({i for i, _, _ in validation}) != len(validation):
        raise ValueError('Need unique two-class validation')
    predictions = predict(texts, labels, query)
    x = encoder.encode(texts)
    z = encoder.encode(query)
    for balanced in (False, True):
        predictions['M2_balanced' if balanced else 'M2'] = logistic(x, labels, z, balanced)
    return dict(scope='ai_assisted_validation_only', independent_evaluation=False,
                training_eligible=False, event_scoring_eligible=False,
                train_lives=TRAIN, validation_live='live_004', train_n=len(labels), train_positive=sum(labels),
                validation_n=len(truth), validation_positive=sum(truth), input_sha256=fingerprint(groups),
                validation_sha256=fingerprint(validation), always_positive=metrics([(y, 1.) for y in truth]),
                models={name: sweep(truth, scores) for name, scores in predictions.items()})


def run(root, folder):
    from training.src.data.assisted_validation import load_validation
    from training.src.data.m2_encoder import FrozenEncoder
    root = root.resolve()
    validation = load_validation(root)
    groups = train_rows(root)
    return compare(groups, validation, FrozenEncoder(folder))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    parser.add_argument('--encoder-dir', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.data_dir, args.encoder_dir), allow_nan=False, indent=2))
