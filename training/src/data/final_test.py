"""Locked live_003 evaluation. Separate multi-reviewer intake, no training or tuning."""
import argparse
from hashlib import sha256
from itertools import groupby
import json
import os
from pathlib import Path

from training.src.data.blind_test_audit import LIVE, LOCK_HASH, verify_lock
from training.src.data.blind_validation import _blind
from training.src.data.lock_m4 import PLAN
from training.src.data.prepare import strict_json
from training.src.data.review import load_release, validate_decisions
from training.src.data.review_diagnostic import metrics

ADJ_HASH = 'a2ef30c2aa195e50810c73a8a07c8a9a230c2ff1ccccaad05b56bb4b1b69ab19'


def resolve(rows, votes, resolutions):
    labels = {}
    conflicts = {i for i, choices in votes.items() if len(set(choices)) > 1}
    if set(votes) != {r['segment_idx'] for r in rows} or len(rows) != len(votes):
        raise ValueError('Incomplete or duplicated inventory')
    for item in resolutions:
        i, pos = item['segment_idx'], item['ui_position']
        if i not in conflicts or not 1 <= pos <= len(rows) or rows[pos-1]['segment_idx'] != i:
            raise ValueError('Adjudication does not match UI conflict')
        labels[i] = item['decision']
        conflicts.remove(i)
    if conflicts:
        raise ValueError('Unresolved test disagreement')
    for i, choices in votes.items():
        if not choices or not set(choices) <= {'positive', 'negative'}:
            raise ValueError('Nonbinary review')
        labels.setdefault(i, choices[0])
    if set(labels.values()) != {'positive', 'negative'}:
        raise ValueError('Expected two resolved classes')
    return {i: int(d == 'positive') for i, d in labels.items()}


def intake(root, folder):
    verify_lock(root, folder)
    raw = (root/'Data_reports/live_003-adjudication-v1.json').read_bytes()
    if sha256(raw).hexdigest() != ADJ_HASH:
        raise ValueError('Adjudication changed')
    record = strict_json(raw.decode('utf8'))
    packet = load_release(root)[LIVE]
    rows = packet['rows']
    source = sha256((root/f'Data_consensus_suggestions/v1/{LIVE}.json').read_bytes()).hexdigest()
    directory = root/'Data_label_review/blind-test-v1'
    if directory.resolve() != directory or {f.name for f in directory.glob('*.json')} != set(record['exports']):
        raise ValueError('Unexpected blind export inventory')
    reviewers, versions, votes = set(), set(), {}
    index = {r['segment_idx']: r for r in rows}
    for name, digest in record['exports'].items():
        path = directory/name
        raw = path.read_bytes()
        if path.resolve() != path or sha256(raw).hexdigest() != digest:
            raise ValueError('Changed blind export')
        doc = strict_json(raw.decode('utf-8-sig'))
        validate_decisions(packet, doc)
        reviewers.add(doc['reviewer'])
        versions.add(doc['annotation_version'])
        for d in doc['decisions']:
            i = d['segment_idx']
            if not _blind(d, index[i], doc, packet, source):
                raise ValueError('Invalid blind provenance')
            votes.setdefault(i, []).append(d['decision'])
    if len(reviewers) != 2 or len(versions) != 1 or len(rows) != PLAN['test_count']:
        raise ValueError('Unexpected reviewer/version or test count')
    labels = resolve(rows, votes, record['resolutions'])
    summary = dict(lock_sha256=LOCK_HASH, adjudication_sha256=ADJ_HASH,
                   labels_sha256=sha256(json.dumps(sorted(labels.items())).encode()).hexdigest(),
                   total=len(labels), positives=sum(labels.values()), overlap=sum(len(v)>1 for v in votes.values()),
                   human_adjudicated=len(record['resolutions']))
    return rows, labels, summary


def score(rows, labels, predict):
    pairs = []
    seen = set()
    for key, run in groupby(rows, key=lambda r: r['context_run_id']):
        block = list(run)
        if not key or key in seen or any(r['live_id'] != LIVE for r in block):
            raise ValueError('Invalid test context')
        if any(b['segment_idx'] != a['segment_idx'] + 1 or b['start'] > a['end']
               for a, b in zip(block, block[1:])):
            raise ValueError('Discontinuous test context')
        seen.add(key)
        scores = predict([r['text'] for r in block])
        pairs.extend((labels[r['segment_idx']], p) for r,p in zip(block, scores, strict=True))
    return dict(candidate=PLAN['candidate'], threshold=PLAN['threshold'], live_id=LIVE, runs=len(seen),
                segment_metrics=metrics(pairs, PLAN['threshold']),
                always_positive=metrics([(y,1.) for y,_ in pairs]), deployment_approved=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--score', action='store_true')
    args = parser.parse_args()
    root = Path('data').resolve()
    folder = Path(os.environ['LOCALAPPDATA'])/'highlight-eval-m4-v1'
    rows, labels, report = intake(root, folder)
    if args.score:
        from training.src.data.cpu_candidates import load_cpu
        output = root/'Data_reports/live_003-locked-test-v1.json'
        if output.exists():
            raise FileExistsError('Test already scored')
        report.update(score(rows, labels, load_cpu(folder, PLAN['candidate'])))
        with output.open('x', encoding='utf8') as f:
            json.dump(report, f, indent=2, allow_nan=False)
    print(json.dumps(report))
