"""Present unlabeled context to Brain and expand checked range drafts for human review."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

from training.src.data.review import digest, load_release, strict_json

MODEL = '9router/Brain'
GUIDE = Path(__file__).resolve().parents[2] / 'brain_annotation.md'


def product(row):
    return next((s for s in row['intervals'] if s['type'] == 'product'), None)


def expand(packet, drafts):
    rows = {r['segment_idx']: r for r in packet['rows']}
    labels = {}
    if not isinstance(drafts, list):
        raise ValueError('Expected an array of suggestions')
    for group in drafts:
        if not isinstance(group, list) or len(group) != 4:
            raise ValueError('Expected [first,last,decision,reason]')
        first, last, decision, reason = group
        if (type(first) is not int or type(last) is not int or first not in rows
                or last not in rows or first > last):
            raise ValueError(f'Invalid or quarantined range {first}:{last}')
        if decision not in ('positive', 'negative', 'uncertain') or not isinstance(reason, str) or not reason.strip():
            raise ValueError(f'Invalid suggestion at {first}')
        for idx in range(first, last + 1):
            if idx in labels or idx not in rows:
                raise ValueError(f'Duplicate or quarantined index {idx}')
            if decision == 'positive' and (not product(rows[idx]) or product(rows[idx]) != product(rows[first])
                    or rows[idx]['context_run_id'] != rows[first]['context_run_id']):
                raise ValueError(f'Positive crosses run/product or lacks product at {idx}, range {first}:{last}')
            labels[idx] = dict(segment_idx=idx, decision=decision, reason=reason.strip(), annotation_source='ai_suggested')
    if rows.keys() != labels.keys():
        raise ValueError(f'Missing indices {sorted(rows.keys() - labels.keys())}')
    return [labels[i] for i in rows]


def build(root, packet):
    live = packet['live_id']
    raw = (root / 'drafts' / f'{live}.json').read_bytes()
    suggestions = expand(packet, strict_json(raw.decode('utf-8-sig')))
    return dict(live_id=live, model=MODEL, manifest_sha256=packet['manifest_sha256'], suggestions=suggestions,
                draft_sha256=digest(raw), guide_sha256=digest(GUIDE.read_bytes()), training_eligible=False)


def published_form(root, packet, model):
    """Reproduce v1, including its two byte-exact draft-path variants."""
    doc = build(root, packet)
    doc['model'] = '9router/' + model
    path = root / 'v1' / (packet['live_id'] + '.json')
    if model in ('Worker', 'Tester') and path.exists():
        alternate = GUIDE.read_bytes().replace(b'data/Data_brain_suggestions/drafts/live_XXX.json',
                                               b'data/Data_tester_suggestions/drafts/live_XXX.json')
        if strict_json(path.read_text(encoding='utf-8')).get('guide_sha256') == digest(alternate):
            doc['guide_sha256'] = digest(alternate)
    return doc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('show', 'check', 'publish'))
    parser.add_argument('live', nargs='?')
    parser.add_argument('offset', type=int, nargs='?', default=0)
    parser.add_argument('limit', type=int, nargs='?', default=35)
    parser.add_argument('--model', choices=['Brain', 'Worker', 'Tester'], default='Brain')
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args()
    packets = load_release(args.data_dir)
    root = args.data_dir.resolve() / f'Data_{args.model.lower()}_suggestions'
    if args.action != 'publish' and args.live not in packets:
        parser.error('Specify a valid live_id')
    if args.action == 'show':
        sys.stdout.reconfigure(encoding='utf-8')
        packet = packets[args.live]
        rows = packet['rows']
        print('total:', len(rows), 'products:', packet['products'])
        for row in rows[args.offset:args.offset + args.limit]:
            print(row['segment_idx'], row['context_run_id'], (product(row) or {}).get('product_id'), row['text'])
        return
    outputs = {}
    for live in packets if args.action == 'publish' else [args.live]:
        doc = published_form(root, packets[live], args.model)
        print(live, len(doc['suggestions']), dict(Counter(s['decision'] for s in doc['suggestions'])))
        outputs[root / 'v1' / f'{live}.json'] = (json.dumps(doc, ensure_ascii=False, indent=2) + '\n').encode()
    if args.action == 'publish':
        for path, content in outputs.items():
            if path.resolve() != path or (path.exists() and path.read_bytes() != content):
                raise ValueError(f'Refusing overwrite or redirection: {path}')
        for path, content in outputs.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            if not path.exists():
                with path.open('xb') as out:
                    out.write(content)


if __name__ == '__main__':
    main()
