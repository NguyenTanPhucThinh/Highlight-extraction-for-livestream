"""Combine three independently published suggestions, never human labels."""
import argparse
from collections import Counter
import json
from pathlib import Path

from training.src.data.brain_suggestions import published_form
from training.src.data.review import load_release, strict_json

MODELS = ('Brain', 'Worker', 'Tester')


def combine(row, suggestions):
    if set(suggestions) != set(MODELS):
        raise ValueError('All three votes required')
    votes = {name: suggestions[name]['decision'] for name in MODELS}
    counts = Counter(votes.values())
    winner, n = counts.most_common(1)[0]
    decision = winner if n >= 2 else 'uncertain'
    priority = n < 3 or decision == 'uncertain' or (row['legacy_positive'] and decision != 'positive')
    reason = '\n'.join(f"{name}: {suggestions[name]['reason']}" for name in MODELS)
    return dict(segment_idx=row['segment_idx'], decision=decision, reason=reason,
                annotation_source='ai_suggested', votes=votes, priority=priority)


def checked_votes(data, packet, model):
    root = data / f'Data_{model.lower()}_suggestions'
    path = root / 'v1' / (packet['live_id'] + '.json')
    if path.resolve() != path:
        raise ValueError(f'Redirected input: {path}')
    published = strict_json(path.read_text(encoding='utf-8'))
    expected = published_form(root, packet, model)
    # Compare serialized forms so booleans cannot stand in for integer indices.
    if json.dumps(published, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError(f'Stale or mismatched votes: {path}')
    return {s['segment_idx']: s for s in published['suggestions']}


def generate(data_dir):
    data = data_dir.resolve()
    outputs = {}
    stats = Counter()
    for live, packet in load_release(data).items():
        sources = {name: checked_votes(data, packet, name) for name in MODELS}
        hints = []
        for row in packet['rows']:
            hint = combine(row, {n: s[row['segment_idx']] for n, s in sources.items()})
            hints.append(hint)
            stats[hint['decision']] += 1
            stats['priority'] += int(hint['priority'])
            stats['unanimous'] += int(len(set(hint['votes'].values())) == 1)
            stats['rows'] += 1
        doc = dict(live_id=live, model='+'.join(MODELS), manifest_sha256=packet['manifest_sha256'],
                   training_eligible=False, suggestions=hints)
        path = data / 'Data_consensus_suggestions' / 'v1' / f'{live}.json'
        content = (json.dumps(doc, indent=2, ensure_ascii=False) + '\n').encode()
        if path.resolve() != path or (path.exists() and path.read_bytes() != content):
            raise ValueError(f'Unsafe path or differing consensus: {path}')
        outputs[path] = content
    for path, content in outputs.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            with path.open('xb') as out:
                out.write(content)
    return dict(stats, lives=len(outputs), training_eligible=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args()
    try:
        print(json.dumps(generate(args.data_dir)))
    except (ValueError, OSError) as error:
        parser.error(str(error))
