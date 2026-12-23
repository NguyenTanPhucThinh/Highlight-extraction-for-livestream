"""Pinned M3 development experiment inputs, not test evaluation or deployment data.

Only raw transcript text is a feature. IDs and labels are used solely to enforce
split membership, deterministic ordering and parity with the accepted comparison.
"""
from hashlib import sha256
import json
from pathlib import Path

TRAIN = ('live_001', 'live_002', 'live_005', 'live_006', 'live_007')
INPUT_SHA256 = 'bc08f1d601cefad8d94c8f7543ad36b36057adc9808811dec655083072c61b57'
VALIDATION_SHA256 = '57d90ae68f0a8fe708fceb18ee69153862a7b6de95d05adef65e08b4e0b43e50'
FILES = {'segments.parquet', 'products.parquet', 'highlights.parquet',
         'splits.json', 'dataset_statistics.json'}


def _fingerprint(value):
    return sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _plan():
    lives = sorted((*TRAIN, 'live_003', 'live_004'))
    folds = []
    for i, test in enumerate(lives):
        validation = lives[(i + 1) % len(lives)]
        folds.append(dict(train=sorted(set(lives) - {validation, test}),
                          validation=validation, test=test, enabled=False))
    return dict(train=list(TRAIN), validation='live_004', test='live_003', folds=folds,
                validation_mode='ai_assisted', independent_evaluation=False)


def load(root: Path) -> tuple[list[str], list[int], list[str], list[int]]:
    """Load 89 train and 211 assisted-validation binary rows from a data root.

    The snapshot remains training-ineligible for production: this loader only
    supports the explicitly scoped offline development experiment.
    No test-live rows, normalized text or annotation/product metadata are read.
    """
    import pyarrow.parquet as pq

    folder = root / 'Data_parquet' / 'assisted-v1'
    manifest = json.loads((folder / 'dataset_manifest.json').read_text(encoding='utf8'))
    if (manifest.get('version') != 'assisted-v1'
            or any(manifest.get(k) is not False for k in
                   ('training_eligible', 'event_scoring_eligible', 'independent_evaluation'))
            or set(manifest.get('sha256', {})) != FILES):
        raise ValueError('Invalid development snapshot manifest')
    for name in sorted(FILES):
        if sha256((folder / name).read_bytes()).hexdigest() != manifest['sha256'][name]:
            raise ValueError(f'Manifest SHA256 mismatch: {name}')
    plan = json.loads((folder / 'splits.json').read_text(encoding='utf8'))
    if plan != _plan():
        raise ValueError('Unexpected split plan')
    report = json.loads((root / 'Data_reports' / 'assisted-comparison-v1.json')
                        .read_text(encoding='utf8'))
    expected = dict(scope='ai_assisted_validation_only', independent_evaluation=False,
                    training_eligible=False, event_scoring_eligible=False,
                    train_lives=list(TRAIN), validation_live='live_004', train_n=89,
                    train_positive=39, validation_n=211, validation_positive=50,
                    input_sha256=INPUT_SHA256, validation_sha256=VALIDATION_SHA256)
    if any(report.get(k) != v for k, v in expected.items()):
        raise ValueError('Comparison report does not match pinned development inputs')

    rows = pq.read_table(folder / 'segments.parquet',
                         columns=['live_id', 'segment_idx', 'text_raw', 'label'],
                         filters=[('live_id', 'in', [*TRAIN, 'live_004']),
                                  ('label', 'in', [0, 1])]).to_pylist()
    rows.sort(key=lambda r: (r['live_id'], r['segment_idx']))
    keys = [(r['live_id'], r['segment_idx']) for r in rows]
    if len(set(keys)) != len(keys) or any(not isinstance(r['text_raw'], str) for r in rows):
        raise ValueError('Duplicate keys or invalid raw text')
    groups = {live: [(r['segment_idx'], r['text_raw'], r['label']) for r in rows
                     if r['live_id'] == live] for live in TRAIN}
    validation = [(r['segment_idx'], r['text_raw'], r['label']) for r in rows
                  if r['live_id'] == 'live_004']
    train = [row for live in TRAIN for row in groups[live]]
    if (len(train) != 89 or len(validation) != 211
            or sum(r[2] for r in train) != 39 or sum(r[2] for r in validation) != 50):
        raise ValueError('Unexpected binary development counts')
    if (_fingerprint(groups) != INPUT_SHA256
            or _fingerprint(validation) != VALIDATION_SHA256):
        raise ValueError('Raw-text group fingerprint mismatch')
    return ([r[1] for r in train], [r[2] for r in train],
            [r[1] for r in validation], [r[2] for r in validation])
