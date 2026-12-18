"""Isolated local CPU development benchmark, never publish a candidate."""
import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from training.src.data.cpu_candidates import CANDIDATES, prepare, load_cpu, expected
from training.src.data.m4_experiment import load
from training.src.data.m3_inputs import INPUT_SHA256, VALIDATION_SHA256


def parity(reference, actual, threshold):
    if len(reference) != 211 or len(actual) != len(reference):
        raise ValueError('Expected 211 unique validation scores')
    if any(not math.isfinite(p) or not 0 <= p <= 1 for p in [*reference, *actual]):
        raise ValueError('Invalid probability')
    error = max(abs(a-b) for a, b in zip(reference, actual))
    flips = sum((a >= threshold) != (b >= threshold) for a,b in zip(reference, actual))
    if error > 1e-4 or flips:
        raise ValueError(f'CPU parity failed: {error}, {flips} flips')
    return dict(max_absolute_error=error, threshold=threshold, flips=flips, count=len(actual))


def benchmark(root, folder, name, repeats, reference):
    from training.src.data.cpu_measure import measure
    _, validation = load(root)
    groups = [[row['text_raw'] for row in run] for run in validation]
    longest = max(groups, key=len)
    if len(longest) < 64:
        raise ValueError('CPU benchmark needs a continuous validation run of at least 64 segments')
    predictor = None

    def loader():
        nonlocal predictor
        predictor = load_cpu(folder, name)
        return predictor

    result = measure(loader, {str(n): longest[:n] for n in (16, 64)}, repeats)
    actual = [p for group in groups for p in predictor(group)]
    result['parity'] = parity(reference, actual, expected(root, name)['tuned']['threshold'])
    result['artifact_bytes'] = sum(p.stat().st_size for p in folder.iterdir())
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    parser.add_argument('--cache', type=Path, default=Path(os.environ.get('LOCALAPPDATA', '.')))
    parser.add_argument('--repeats', type=int, default=20)
    parser.add_argument('--candidate', choices=CANDIDATES)
    parser.add_argument('--stage', choices=('fit', 'cpu'))
    parser.add_argument('--folder', type=Path)
    args = parser.parse_args()
    if args.stage and (not args.candidate or not args.folder):
        parser.error('--stage requires --candidate and --folder')
    root = args.data_dir.resolve()
    if args.stage == 'fit':
        scores = prepare(root, args.cache, args.folder, args.candidate)
        (args.folder.parent / 'reference.json').write_text(json.dumps(scores, allow_nan=False))
        return
    if args.stage == 'cpu':
        scores = json.loads((args.folder.parent / 'reference.json').read_bytes())
        print(json.dumps(benchmark(root, args.folder, args.candidate, args.repeats, scores), allow_nan=False))
        return
    report = dict(scope='assisted_validation_cpu_only', independent_evaluation=False,
                  train_hash=INPUT_SHA256, validation_hash=VALIDATION_SHA256, threads=2, models={})
    for name in ([args.candidate] if args.candidate else CANDIDATES):
        print('Reconstructing', name, file=sys.stderr, flush=True)
        with TemporaryDirectory() as tmp:
            cmd = [sys.executable, '-m', __spec__.name, '--candidate', name, '--folder',
                   str(Path(tmp)/'model'), '--data-dir', str(root), '--cache', str(args.cache),
                   '--repeats', str(args.repeats)]
            env = dict(os.environ, OMP_NUM_THREADS='2', MKL_NUM_THREADS='2', OPENBLAS_NUM_THREADS='2',
                       CUBLAS_WORKSPACE_CONFIG=':4096:8', HF_HUB_OFFLINE='1')
            subprocess.run(cmd + ['--stage', 'fit'], check=True, env=env)
            print('Measuring CPU', name, file=sys.stderr, flush=True)
            env['CUDA_VISIBLE_DEVICES'] = ''
            result = subprocess.check_output(cmd + ['--stage', 'cpu'], env=env)
            report['models'][name] = json.loads(result)
            print(name, 'PASS', result.decode().strip(), file=sys.stderr, flush=True)
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
