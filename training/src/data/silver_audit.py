"""Read-only AI agreement on frozen development labels, never Silver training."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path

from training.src.data.consensus import MODELS
from training.src.data.group_generalization import TRAIN, INPUT_SHA256, SNAPSHOT, load
from training.src.data.prepare import strict_json
from training.src.data.silver_stats import summarize


def vote(row):
    values = row['votes']
    if set(values) != set(MODELS) or not set(values.values()) <= {'positive','negative','uncertain'}:
        raise ValueError('Invalid votes')
    winner, n = Counter(values.values()).most_common(1)[0]
    decision = winner if n >= 2 else 'uncertain'
    if row['decision'] != decision or row['annotation_source'] != 'ai_suggested':
        raise ValueError('Invalid majority')
    return decision, n


def actions(root, live, hints, digest, manifest):
    if live not in TRAIN:
        raise ValueError('Not train')
    result = {}
    for path in sorted((root/'Data_label_review').rglob(f'{live}-*-review_progress*.json')):
        if path.resolve() != path:
            raise ValueError('Redirected export')
        doc = strict_json(path.read_text(encoding='utf-8-sig'))
        if doc['live_id'] != live or doc['manifest_sha256'] != manifest:
            raise ValueError('Wrong release')
        for d in doc['decisions']:
            i = d['segment_idx']
            p = strict_json(d['notes'].splitlines()[0])
            hint = hints[i]
            if (p['suggestion_sha256'] != digest or p['manifest_sha256'] != manifest
                    or p['ai_decision'] != hint['decision'] or p['votes'] != hint['votes']
                    or p['review_mode'] != 'ai_assisted' or p['annotation_source'] != 'human_reviewed'
                    or p['action'] not in ('human_override','explicit_accept_ai')
                    or (p['action'] == 'explicit_accept_ai' and d['decision'] != hint['decision'])):
                raise ValueError('Inconsistent review evidence')
            item = (d['decision'], p['action'])
            if result.setdefault(i, item) != item:
                raise ValueError('Conflicting actions')
    return result


def audit(root):
    root = root.resolve()
    cohorts = load(root)
    groups = defaultdict(list)
    hashes = {}
    for live in TRAIN:
        path = root/'Data_consensus_suggestions/v1'/f'{live}.json'
        if path.resolve() != path:
            raise ValueError('Redirected suggestions')
        raw = path.read_bytes()
        hashes[live] = sha256(raw).hexdigest()
        doc = strict_json(raw.decode())
        hints = {s['segment_idx']:s for s in doc['suggestions']}
        rows = [r for block in cohorts[live] for r in block]
        if (doc['live_id'] != live or doc['training_eligible'] is not False
                or len(hints) != len(doc['suggestions']) or set(hints) != {r['segment_idx'] for r in rows}):
            raise ValueError('Invalid suggestion inventory')
        reviewed = actions(root, live, hints, hashes[live], doc['manifest_sha256'])
        for row in rows:
            i, y = row['segment_idx'], row['label']
            if y not in (0,1):
                continue
            label, action = reviewed[i]
            if label != ('negative','positive')[y]:
                raise ValueError('Mismatched frozen gold')
            decision, count = vote(hints[i])
            for name in ('consensus', live, action):
                groups[name].append((y,decision))
            for name in MODELS:
                groups[name].append((y,hints[i]['votes'][name]))
            for name, size in [('unanimous',3),('two_of_three',2)]:
                pair = (y,decision if count == size else 'uncertain')
                groups[name].append(pair)
                groups[f'{name}_{action}'].append(pair)
    return dict(scope='train_only_ai_assisted_agreement',training_eligible=False,
                independent=False, input_sha256=INPUT_SHA256, snapshot_sha256=SNAPSHOT,
                suggestion_sha256=hashes, groups={k:summarize(v) for k,v in groups.items()})


if __name__ == '__main__':
    print(json.dumps(audit(Path('data')),indent=2,allow_nan=False))
