"""Check the sealed evaluation candidate and blind human intake without scoring."""
from hashlib import sha256
import json
import os
from pathlib import Path

from training.src.data.blind_validation import _blind
from training.src.data.active_review import _human_decisions
from training.src.data.lock_m4 import PLAN
from training.src.data.review import load_release
from training.src.data.review_progress import collect_progress

LOCK_HASH = '493025cdbc0edf31f321471785259dee284c3925b50fb954361cdda7b9bbfe3e'
LIVE = PLAN['test_live']


def verify_lock(root, folder):
    raw = (root/'Data_reports/m4-lock-v1.json').read_bytes()
    if sha256(raw).hexdigest() != LOCK_HASH:
        raise ValueError('Evaluation lock changed')
    plan = json.loads(raw)
    files = plan.pop('files')
    if plan != PLAN:
        raise ValueError('Unexpected evaluation plan')
    for directory, hashes in ((folder, files), (root/'Data_reports', PLAN['evidence'])):
        for name, expected in hashes.items():
            if sha256((directory/name).read_bytes()).hexdigest() != expected:
                raise ValueError('Evaluation dependency changed')
    if sha256((root/'Data_parquet/assisted-v1/segments.parquet').read_bytes()).hexdigest() != PLAN['snapshot_sha256']:
        raise ValueError('Snapshot changed')


def audit(root, folder):
    root = root.resolve()
    verify_lock(root, folder)
    if (root/'Data_reports/live_003-adjudication-v1.json').exists():
        from training.src.data.final_test import intake
        _, labels, _ = intake(root, folder)
        return dict(live_id=LIVE, locked=True, missing=0, invalid=0, uncertain=0,
                    resolved=len(labels), ready=len(labels) == PLAN['test_count'])
    if any((root/'Data_label_review/blind-test-v1').rglob('*.json')):
        raise ValueError('Dedicated blind exports require separate adjudication')
    packets = load_release(root)
    packet = packets[LIVE]
    if len(packet['rows']) != PLAN['test_count']:
        raise ValueError('Unexpected test inventory')
    identity = next(l for l in collect_progress(root)['lives'] if l['live_id'] == LIVE)
    decisions = _human_decisions(root, packets)[LIVE]
    source_hash = sha256((root/f'Data_consensus_suggestions/v1/{LIVE}.json').read_bytes()).hexdigest()
    counts = dict(missing=0, invalid=0, uncertain=0, resolved=0)
    for row in packet['rows']:
        d = decisions.get(row['segment_idx'])
        if d is None:
            counts['missing'] += 1
        elif not _blind(d, row, identity, packet, source_hash):
            counts['invalid'] += 1
        elif d['decision'] == 'uncertain':
            counts['uncertain'] += 1
        else:
            counts['resolved'] += 1
    return dict(live_id=LIVE, locked=True, **counts, ready=counts['resolved'] == PLAN['test_count'])


if __name__ == '__main__':
    print(json.dumps(audit(Path('data'), Path(os.environ['LOCALAPPDATA'])/'highlight-eval-m4-v1')))
