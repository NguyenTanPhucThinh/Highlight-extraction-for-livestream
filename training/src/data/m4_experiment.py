"""Offline context experiment. No inference artifact or test evaluation."""
import argparse
from hashlib import sha256
from itertools import groupby
import json
import math
from pathlib import Path

from training.src.data import m3_inputs
from training.src.data.assisted_comparison import sweep
from training.src.data.m2_encoder import FrozenEncoder, ARTIFACT_SHA256

SNAPSHOT = 'f6639f747fa10a16f4991a796701d30ae832be1545b25414ad7cc7cd5f0c54c5'
VAL = 'live_004'


def split_rows(rows):
    groups = ([], [])
    seen = set()
    for key, items in groupby(rows, key=lambda r: (r['live_id'], r['context_run_id'])):
        live, run_id = key
        if key in seen or not run_id or live not in (*m3_inputs.TRAIN, VAL):
            raise ValueError('Invalid or repeated context')
        seen.add(key)
        run = list(items)
        for a, b in zip(run, run[1:]):
            if b['segment_idx'] != a['segment_idx'] + 1 or b['start_sec'] > a['end_sec']:
                raise ValueError('Discontinuous context')
        if any(r['label'] not in ((0, 1) if live == VAL else (-2, -1, 0, 1)) for r in run):
            raise ValueError('Invalid label')
        groups[int(live == VAL)].append(run)
    return groups


def load(root):
    import pyarrow.parquet as pq
    x, y, v, w = m3_inputs.load(root)
    path = root / 'Data_parquet/assisted-v1/segments.parquet'
    if sha256(path.read_bytes()).hexdigest() != SNAPSHOT:
        raise ValueError('Context snapshot changed')
    rows = pq.read_table(path, columns=['live_id', 'context_run_id', 'segment_idx', 'text_raw',
                                        'label', 'start_sec', 'end_sec'],
                         filters=[('live_id', 'in', [*m3_inputs.TRAIN, VAL])]).to_pylist()
    train, val = split_rows(rows)
    for runs, texts, labels in ((train, x, y), (val, v, w)):
        binary = [(r['text_raw'], r['label']) for run in runs for r in run if r['label'] >= 0]
        if binary != list(zip(texts, labels, strict=True)):
            raise ValueError('Not the M3 cohort')
    return train, val


def lookahead(runs, window, stride):
    if not 0 < stride <= window:
        raise ValueError('Invalid stride')
    delays = []
    for run in runs:
        waits = [0.] * len(run)
        for start in range(0, len(run), stride):
            end = min(len(run), start + window)
            for i in range(start, end):
                waits[i] = max(waits[i], run[end-1]['end_sec'] - run[i]['end_sec'])
            if end == len(run):
                break
        delays.extend(waits)
    delays.sort()
    return {f'p{p}_sec': round(delays[math.ceil(p * len(delays) / 100) - 1], 3) for p in (50, 95, 100)}


def embeddings(encoder, runs):
    import torch
    return [(torch.tensor(encoder.encode([r['text_raw'] for r in run]), dtype=torch.float32),
             torch.tensor([r['label'] for r in run], dtype=torch.long)) for run in runs]


def run(root, folder, device):
    import os
    if device == 'cuda':
        os.environ.setdefault('CUBLAS_WORKSPACE_CONFIG', ':4096:8')
    import torch
    from training.src.data.m4_training import train
    torch.set_num_threads(2)
    train_rows, val_rows = load(root)
    encoder = FrozenEncoder(folder)
    fit, val = embeddings(encoder, train_rows), embeddings(encoder, val_rows)
    truth = [r['label'] for group in val_rows for r in group]
    results = {}
    for window in (16, 64):
        stride = window // 2
        for balanced in (False, True):
            _, scores, history = train(fit, val, window=window, stride=stride, device=device,
                                       seed=363, epochs=10, balanced=balanced)
            if len(scores) != 211 or not all(0 <= p <= 1 for p in scores):
                raise ValueError('Invalid unique validation probabilities')
            name = f'M4_{window}' + ('_balanced' if balanced else '')
            results[name] = dict(window=window, stride=stride, balanced=balanced, history=history,
                                 best_epoch=min(history, key=lambda h: h['val_loss'])['epoch'],
                                 lookahead=lookahead(val_rows, window, stride), **sweep(truth, scores))
    return dict(scope='assisted_validation', independent_evaluation=False, training_eligible=False,
                event_scoring_eligible=False, device=device, seed=363, torch_version=torch.__version__,
                train_hash=m3_inputs.INPUT_SHA256, validation_hash=m3_inputs.VALIDATION_SHA256,
                snapshot_sha256=SNAPSHOT, encoder=ARTIFACT_SHA256, train_runs=len(fit), val_runs=len(val),
                train_context_n=sum(map(len, train_rows)), train_n=89, val_n=len(truth), models=results)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    parser.add_argument('--encoder-dir', type=Path, required=True)
    parser.add_argument('--device', choices=['cpu', 'cuda'], default='cpu')
    args = parser.parse_args()
    print(json.dumps(run(args.data_dir, args.encoder_dir, args.device), indent=2, allow_nan=False))
