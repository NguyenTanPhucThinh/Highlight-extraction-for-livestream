"""Freeze one experimental model before receiving any independent test labels."""
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from training.src.data.cpu_candidates import prepare
from training.src.data.m4_experiment import SNAPSHOT
from training.src.data.review_progress import collect_progress

EVIDENCE = {'m4-context-v1.json': '77eaea894b680c7b155c85b9b1d30dd371ea87c7d2caf0416784c481debbed21',
            'cpu-benchmark-v1.json': 'c88726f776302fc7866c4ab0bba3c928f5ac85ad77ab775357ab01bc94ed770f'}
PLAN = dict(candidate='M4.2', threshold=.45, window=16, stride=8, balanced=True, seed=363,
            best_epoch=4, snapshot_sha256=SNAPSHOT, evidence=EVIDENCE, test_live='live_003',
            test_count=82, scope='blind_segment_evaluation_only', deployment_approved=False)


def check_unopened(root):
    if any((root/'Data_label_review/blind-test-v1').rglob('*.json')):
        raise ValueError('Test review already started')
    live = next(l for l in collect_progress(root)['lives'] if l['live_id'] == PLAN['test_live'])
    if live['reviewed'] != 0 or live['human_missing'] != PLAN['test_count']:
        raise ValueError('Test review already started')
    for name, digest in EVIDENCE.items():
        if sha256((root/'Data_reports'/name).read_bytes()).hexdigest() != digest:
            raise ValueError('Accepted development report changed')


def freeze(root, cache):
    dest = cache / 'highlight-eval-m4-v1'
    record = root / 'Data_reports/m4-lock-v1.json'
    if dest.exists() or record.exists():
        raise FileExistsError('Refusing to replace evaluation lock')
    check_unopened(root)
    with TemporaryDirectory(dir=cache) as tmp:
        folder = Path(tmp) / 'candidate'
        prepare(root, cache, folder, PLAN['candidate'])
        files = {file.name: sha256(file.read_bytes()).hexdigest() for file in folder.iterdir()}
        check_unopened(root)
        folder.rename(dest)
        with record.open('x', encoding='utf8') as out:
            json.dump(dict(PLAN, files=files), out, indent=2, sort_keys=True)
    print('M4.2 locked before blind review:', sha256(record.read_bytes()).hexdigest())


if __name__ == '__main__':
    os.environ.setdefault('CUBLAS_WORKSPACE_CONFIG', ':4096:8')
    freeze(Path('data').resolve(), Path(os.environ['LOCALAPPDATA']))
