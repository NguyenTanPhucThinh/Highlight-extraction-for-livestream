"""Read-only live_004 assisted validation; not independent held-out evaluation.

Only explicit human overrides with exact quick_review AI-assisted provenance
are admitted. This does not certify training or event-scoring eligibility.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from training.src.data.prepare import strict_json
from training.src.data.quick_review import MODEL, validate_suggestions
from training.src.data.review import digest, load_release, validate_decisions
from training.src.data.review_progress import collect_progress


LIVE = 'live_004'


def load_validation(root: Path) -> list[tuple[int, str, int]]:
    """Return sorted usable human labels, rejecting any incomplete/mismatched input.

    Validate the release and the entire export intake, including conflicting
    backups. Labels come exclusively from resolved human decisions, never hints
    or legacy seeds. No files are created or modified.
    """
    root = Path(root).resolve()
    packets = load_release(root)
    if LIVE not in packets:
        raise ValueError('Missing assisted validation live')
    packet = packets[LIVE]
    progress = collect_progress(root)
    identity = next(item for item in progress['lives'] if item['live_id'] == LIVE)
    if not (identity['resolved_review_complete'] and identity['two_class_available']):
        raise ValueError('Complete resolved two-class human review required')

    decisions = {}
    for export in progress['exports']:
        if export['live_id'] != LIVE:
            continue
        path = root / 'Data_label_review' / export['path']
        if path.resolve() != path:
            raise ValueError('Redirected human export')
        raw = path.read_bytes()
        if digest(raw) != export['sha256']:
            raise ValueError('Human export changed during validation')
        document = strict_json(raw.decode('utf-8-sig'))
        validate_decisions(packet, document)
        if any(document[key] != identity[key] for key in ('reviewer', 'annotation_version')):
            raise ValueError('Human identity/version mismatch')
        for decision in document['decisions']:
            idx = decision['segment_idx']
            if idx in decisions and decisions[idx] != decision:
                raise ValueError('Conflicting human decisions')
            decisions[idx] = decision

    source = root / 'Data_consensus_suggestions' / 'v1' / f'{LIVE}.json'
    if source.resolve() != source:
        raise ValueError('Redirected consensus source')
    raw = source.read_bytes()
    suggestions = strict_json(raw.decode('utf-8-sig'))
    validate_suggestions(packet, suggestions)
    suggestion_hash = digest(raw)
    hints = {hint['segment_idx']: hint for hint in suggestions['suggestions']}
    if set(decisions) != {row['segment_idx'] for row in packet['rows']}:
        raise ValueError('Missing human decisions')

    result = []
    for row in sorted(packet['rows'], key=lambda item: item['segment_idx']):
        idx = row['segment_idx']
        decision, hint = decisions[idx], hints[idx]
        if decision['decision'] not in ('positive', 'negative'):
            raise ValueError('Unresolved human decision')
        expected = dict(
            annotation_source='human_reviewed', action='human_override', model=MODEL,
            suggestion_sha256=suggestion_hash, manifest_sha256=packet['manifest_sha256'],
            review_mode='ai_assisted', reviewer=identity['reviewer'],
            annotation_version=identity['annotation_version'], evidence_quote=row['text'],
            ai_decision=hint['decision'], ai_reason=hint['reason'], votes=hint['votes'])
        provenance = strict_json(decision['notes'].split('\n', 1)[0])
        if (provenance != expected or decision['evidence'] != row['text']
                or decision['hard_negative'] is not False):
            raise ValueError('Exact assisted human_override provenance required')
        result.append((idx, row['text'], int(decision['decision'] == 'positive')))
    if {label for _, _, label in result} != {0, 1}:
        raise ValueError('Both human classes required')
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args(argv)
    flags = dict(assisted_validation=True, independent_validation=False,
                 training_eligible=False, event_scoring_eligible=False)
    try:
        rows = load_validation(args.data_dir)
    except (OSError, ValueError, KeyError, TypeError, RecursionError, StopIteration):
        # Never expose transcript, identities, paths or other lives in errors.
        print(json.dumps(dict(flags, validation_ready=False,
                              error='Assisted validation inputs rejected safely'), sort_keys=True))
        return 1
    print(json.dumps(dict(flags, validation_ready=True,
                          positive=sum(label == 1 for _, _, label in rows),
                          negative=sum(label == 0 for _, _, label in rows)), sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
