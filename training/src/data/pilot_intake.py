"""Read-only pilot-blind-v1 intake. No automatic approval, fitting or label writes."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re

from training.src.data.group_generalization import TRAIN, SNAPSHOT
from training.src.data.prepare import strict_json
from training.src.data.silver_audit import vote
from training.src.data.silver_blind import packet
from training.src.data.silver_stats import summarize

SAMPLE = 'bab105c4bf841fb6cebabe27d32a7d28a2ecfbc673673011ae0468479670ed3c'
AUDIT = '2f3fbc9dcdd28acd2d2f5050b706af18e94050a4a098ce1f7d97a1ba20dc19d0'


def evaluate(labels, hints):
    if (labels.keys() != hints.keys() or len(labels) != 50
            or Counter(live for live, _ in labels) != {live:10 for live in TRAIN}):
        raise ValueError('Wrong pilot keys')
    groups = {name: [] for name in ('consensus','unanimous','two_of_three')}
    for key, label in labels.items():
        hint = hints[key]
        if (label not in ('positive','negative','uncertain') or type(key[1]) is not int
                or type(hint['segment_idx']) is not int or hint['segment_idx'] != key[1]):
            raise ValueError('Invalid label or suggestion index')
        suggestion, count = vote(hint)
        if label == 'uncertain':
            continue
        y = int(label == 'positive')
        groups['consensus'].append((y, suggestion))
        for name, size in [('unanimous',3),('two_of_three',2)]:
            groups[name].append((y, suggestion if count == size else 'uncertain'))
    resolved = len(groups['consensus'])
    return dict(total=len(labels), resolved=resolved, uncertain=len(labels)-resolved,
                training_eligible=False, groups={k:summarize(v) for k,v in groups.items()})


def verified(path, digest):
    if path.resolve() != path or not path.is_file():
        raise ValueError('Invalid frozen source path')
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError('Changed pre-pilot evidence')
    return strict_json(raw.decode('utf8'))


def suggestions(root, labels):
    hashes = verified(root/'Data_reports/silver-audit-v2.json', AUDIT)['suggestion_sha256']
    hints = {}
    for live in TRAIN:
        doc = verified(root/'Data_consensus_suggestions/v1'/f'{live}.json', hashes[live])
        if doc['live_id'] != live or doc['training_eligible'] is not False:
            raise ValueError('Wrong suggestion provenance')
        for hint in doc['suggestions']:
            key = live, hint['segment_idx']
            if key in labels:
                if key in hints:
                    raise ValueError('Duplicate hint')
                hints[key] = hint
    return hints


def intake(root):
    from training.src.data.pilot_validation import validate
    root = root.resolve()
    files = list((root/'Data_reports').glob('pilot-blind-*.json'))
    if not files:
        return dict(status='waiting_for_review', training_eligible=False)
    if len(files) != 1 or not re.fullmatch(r'pilot-blind-[0-9]+\.json',files[0].name):
        raise ValueError('Expected exactly one original pilot export')
    path = files[0]
    if path.resolve() != path or not path.is_file() or path.stat().st_size > 65536:
        raise ValueError('Unsafe or oversized export')
    raw = path.read_bytes()
    data = packet(root)
    if data['sample'] != SAMPLE or data['snapshot'] != SNAPSHOT:
        raise ValueError('Pilot version changed')
    labels = validate(raw, data)
    report = evaluate(labels, suggestions(root, labels))
    return dict(status='validated_only', review_mode='blind', identity_verified=False,
                sample=SAMPLE, snapshot=SNAPSHOT, audit_sha256=AUDIT,
                export_sha256=sha256(raw).hexdigest(), **report)


if __name__ == '__main__':
    try:
        result = intake(Path('data'))
    except (ValueError, KeyError, TypeError, OSError, RecursionError):
        print(json.dumps(dict(status='rejected', training_eligible=False)))
        raise SystemExit(1) from None
    print(json.dumps(result, indent=2, allow_nan=False))
