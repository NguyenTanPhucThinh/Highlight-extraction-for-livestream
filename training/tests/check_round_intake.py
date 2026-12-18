"""Audit a completed round against validated exports, without printing reviewer details."""
from collections import Counter
from pathlib import Path
import argparse
import json

from training.src.data.review import digest, strict_json
from training.src.data.review_progress import collect_progress


def audit(root, number):
    report = collect_progress(root)
    decisions = {}
    for entry in report['exports']:
        raw = (root / 'Data_label_review' / entry['path']).read_bytes()
        if digest(raw) != entry['sha256']:
            raise ValueError('Export changed during audit')
        doc = strict_json(raw.decode('utf-8-sig'))
        for row in doc['decisions']:
            decisions[doc['live_id'], row['segment_idx']] = row['decision']
    previous = set()
    for n in range(1, number + 1):
        plan = strict_json((root / 'Data_reports' / f'round-{n}.json').read_text(encoding='utf-8-sig'))
        keys = {(r['live_id'], r['segment_idx']) for r in plan['queue']}
        if not keys or len(keys) != len(plan['queue']) or previous & keys:
            raise ValueError(f'Round {n}: empty or repeated selection')
        if any(live not in plan['train_lives'] or live in (plan['test_live'], plan['validation_live']) for live, _ in keys):
            raise ValueError(f'Round {n}: invalid training group')
        missing = keys - decisions.keys()
        if missing:
            raise ValueError(f'Round {n}: missing {len(missing)} decisions')
        previous.update(keys)
    return dict(round=number, covered=len(keys), labels=Counter(decisions[k] for k in keys),
                exports=report['export_count'], total=len(decisions), all_labels=Counter(decisions.values()))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('number', type=int)
    args = parser.parse_args()
    if args.number < 1:
        parser.error('Positive round number required')
    print(json.dumps(audit(Path('data'), args.number)))
