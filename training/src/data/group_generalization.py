"""Nested leave-one-live-out diagnostics, development train pool only."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
from statistics import mean

from training.src.data.m3_inputs import TRAIN, INPUT_SHA256
from training.src.data.m4_experiment import SNAPSHOT, split_rows, embeddings
from training.src.data.m2_encoder import FrozenEncoder
from training.src.data.review_diagnostic import metrics

FIXED = .45


def load(root):
    import pyarrow.parquet as pq
    path = root / 'Data_parquet/assisted-v1/segments.parquet'
    if sha256(path.read_bytes()).hexdigest() != SNAPSHOT:
        raise ValueError('Unexpected development snapshot')
    rows = pq.read_table(path, columns=['live_id','segment_idx','context_run_id','start_sec',
                                        'end_sec','text_raw','label'],
                         filters=[('live_id','in',list(TRAIN))]).to_pylist()
    runs, val = split_rows(rows)
    groups = {live: [run for run in runs if run[0]['live_id'] == live] for live in TRAIN}
    binary = {live: [(r['segment_idx'],r['text_raw'],r['label']) for run in groups[live]
                     for r in run if r['label'] >= 0] for live in TRAIN}
    if val or sha256(json.dumps(binary, sort_keys=True).encode()).hexdigest() != INPUT_SHA256:
        raise ValueError('Incorrect grouped training cohort')
    return groups


def select(inner):
    def rank(i):
        per_live = [metrics(pairs, i/20) for pairs in inner.values()]
        return (mean(m['f1'] for m in per_live), mean(m['precision'] for m in per_live),
                -abs(i-9), i)
    return max(range(1,20), key=rank) / 20


def folds(predict):
    for held in TRAIN:
        fit = tuple(l for l in TRAIN if l != held)
        inner = {v: predict(tuple(l for l in fit if l != v), v) for v in fit}
        threshold = select(inner)
        yield held, fit, threshold, predict(fit, held)


def run(root, folder, device):
    if device == 'cuda':
        os.environ.setdefault('CUBLAS_WORKSPACE_CONFIG', ':4096:8')
    import torch
    from training.src.data.m4_training import train
    from training.src.data.group_stability import summarize
    torch.set_num_threads(2)
    encoder = FrozenEncoder(folder)
    data = {live: embeddings(encoder, runs) for live, runs in load(root).items()}

    def predict(fit, held):
        if held in fit or set(fit) - set(TRAIN) or held not in TRAIN:
            raise ValueError('Invalid fold')
        fit_runs = [run for live in fit for run in data[live]]
        _, scores, _ = train(fit_runs, data[held], balanced=True, device=device, seed=363,
                             epochs=4, fixed_epochs=True, window=16, stride=8)
        labels = torch.cat([y for _, y in data[held]]).tolist()
        return [(y, p) for y, p in zip(labels, scores, strict=True) if y >= 0]

    per_live, pooled = {}, []
    for held, fit, threshold, pairs in folds(predict):
        pooled.extend(pairs)
        per_live[held] = dict(fit_lives=fit, n=len(pairs), positives=sum(y for y,_ in pairs),
                              nested_threshold=threshold, nested=metrics(pairs,threshold),
                              always_positive=metrics([(y,1.) for y,_ in pairs]),
                              **summarize(pairs,FIXED))
    macro = {k: {m: mean(f[k][m] for f in per_live.values()) for m in ('precision','recall','f1','ap')}
             for k in ('fixed','nested','always_positive')}
    return dict(scope='exploratory_train_only_nested_logo', independent_evaluation=False,
                deployment_approved=False, device=device, seed=363, fixed_epochs=4,
                fixed_threshold=FIXED, input_sha256=INPUT_SHA256, snapshot_sha256=SNAPSHOT,
                model='M4.2', folds=per_live, macro=macro, pooled_fixed=metrics(pooled,FIXED))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--encoder-dir', type=Path, required=True)
    parser.add_argument('--device', choices=['cpu','cuda'], default='cpu')
    args = parser.parse_args()
    print(json.dumps(run(Path('data'),args.encoder_dir,args.device), indent=2, allow_nan=False))
