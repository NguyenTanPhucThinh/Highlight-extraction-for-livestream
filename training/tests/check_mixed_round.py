"""Verify mixed selection independently against the entire uncertainty ranking."""
import hashlib
import json
from pathlib import Path
import sys

from training.src.data.active_review import select_queue
from training.tests import check_active_review as acceptance


def check(path):
    plan = json.loads(path.read_bytes())
    seed = plan['mixed_seed']
    if type(seed) is not int:
        raise ValueError('Seed must be an integer')
    full = select_queue(acceptance.DATA, acceptance.TEST_LIVE, acceptance.VALIDATION_LIVE, 100000)
    assert len(full['queue']) == plan['candidate_count'] == full['candidate_count']
    reviewed = set()
    for export in (acceptance.DATA / 'Data_label_review').rglob('*.json'):
        doc = json.loads(export.read_bytes())
        reviewed.update((doc['live_id'], row['segment_idx']) for row in doc['decisions'])
    eligible = {(live, row['segment_idx']) for live in full['train_lives']
                for row in acceptance.jsonl(acceptance.DATA / 'Data_text_release' / 'v1' / 'transcripts' / f'{live}.jsonl')}
    assert {(r['live_id'], r['segment_idx']) for r in full['queue']} == eligible - reviewed
    assert len(plan['queue']) == 25
    for live in full['train_lives']:
        pool = [row for row in full['queue'] if row['live_id'] == live]
        pool.sort(key=lambda r: (r['score'], r['segment_idx']))
        samples = sorted(pool[3:], key=lambda row: hashlib.sha256(
            f"{seed}:{live}:{row['segment_idx']}".encode()).digest())[:2]
        actual = [row for row in plan['queue'] if row['live_id'] == live]
        assert len(actual) == 5 and actual == pool[:3] + samples, live
    original = acceptance.CLI
    try:
        acceptance.CLI = original + ['--mixed-seed', str(seed)]
        assert acceptance.run(acceptance.DATA) == plan
        acceptance.check()
    finally:
        acceptance.CLI = original
    print('PASS: 15 uncertain + 10 sampled; deterministic, held-out mutations isolated')


if __name__ == '__main__':
    check(Path(sys.argv[1]))
