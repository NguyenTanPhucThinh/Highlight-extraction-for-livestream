"""Train-only pilot error profiles. No transcript or per-person output."""
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import median

from training.src.data.pilot_gold import EXPORT
from training.src.data.pilot_intake import TRAIN, SAMPLE, intake, packet, verified, suggestions, vote
from training.src.data.pilot_text import features


def profile(rows, labels, hints):
    keys = [(r['live_id'],r['segment_idx']) for r in rows]
    if (len(keys) != len(set(keys)) or set(keys) != labels.keys() or labels.keys() != hints.keys()
            or Counter(k[0] for k in keys) != {live:10 for live in TRAIN}):
        raise ValueError('Pilot inventory mismatch')
    counts = {live:Counter() for live in TRAIN}
    buckets = defaultdict(list)
    errors = []
    for key,row in zip(keys,rows,strict=True):
        truth = labels[key]
        if truth not in ('positive','negative') or hints[key]['segment_idx'] != key[1]:
            raise ValueError('Unexpected decision or hint')
        pred,n = vote(hints[key])
        outcome = 'abstain' if pred == 'uncertain' else (
            ('t' if pred == truth else 'f') + ('p' if pred == 'positive' else 'n'))
        counts[key[0]][outcome] += 1
        stats = features(row['text'],row['before'],row['after'])
        buckets[outcome].append(stats)
        if outcome != 'abstain':
            buckets['wrong' if pred != truth else 'correct'].append(stats)
        if outcome in ('fp','fn'):
            errors.append(dict(live=key[0],idx=key[1],outcome=outcome,votes=n))
    summary = {name:dict(n=len(items),medians={k:median(x[k] for x in items) for k in items[0]})
               for name,items in buckets.items()}
    return dict(per_live={l:{k:c[k] for k in ('tp','fp','tn','fn','abstain')} for l,c in counts.items()},
                profiles=summary, errors=errors, training_eligible=False)


def run(root):
    root = root.resolve()
    if intake(root).get('export_sha256') != EXPORT:
        raise ValueError('Unexpected pilot')
    doc = verified(root/'Data_reports/pilot-blind-1797528423332.json',EXPORT)
    labels = {(x['live_id'],x['segment_idx']):x['decision'] for x in doc['decisions']}
    return dict(sample=SAMPLE,export_sha256=EXPORT,
                **profile(packet(root)['rows'],labels,suggestions(root,labels)))


if __name__ == '__main__':
    print(json.dumps(run(Path('data')),indent=2,allow_nan=False))
