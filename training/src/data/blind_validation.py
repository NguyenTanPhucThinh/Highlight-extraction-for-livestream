"""Read-only blind-provenance audit for live_004, not training certification.

Recorded blind mode cannot prove that a reviewer never saw hints, including
outside this interface or before making a decision.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from training.src.data.active_review import _human_decisions
from training.src.data.prepare import strict_json
from training.src.data.quick_review import MODEL, validate_suggestions
from training.src.data.review import digest, load_release
from training.src.data.review_progress import collect_progress


LIVE = 'live_004'
LIMITATION = 'Recorded blind mode cannot prove that a reviewer never saw hints.'
BLIND_FIELDS = {
    'annotation_source', 'action', 'model', 'suggestion_sha256',
    'manifest_sha256', 'review_mode', 'reviewer', 'annotation_version',
    'evidence_quote',
}


def _blind(decision: dict, row: dict, identity: dict, packet: dict,
           suggestion_sha256: str) -> bool:
    """Check only the machine provenance line; free-text notes are not proof."""
    try:
        provenance = strict_json(decision['notes'].split('\n', 1)[0])
    except (ValueError, TypeError, RecursionError):
        return False
    return (
        isinstance(provenance, dict) and set(provenance) == BLIND_FIELDS
        and provenance['annotation_source'] == 'human_reviewed'
        and provenance['action'] == 'human_override'
        and provenance['model'] == MODEL
        and provenance['review_mode'] == 'blind'
        and provenance['manifest_sha256'] == packet['manifest_sha256']
        and provenance['suggestion_sha256'] == suggestion_sha256
        and provenance['reviewer'] == identity['reviewer']
        and provenance['annotation_version'] == identity['annotation_version']
        and provenance['evidence_quote'] == row['text']
        and decision['evidence'] == row['text']
    )


def audit(data_dir: Path) -> dict:
    """Validate all exports, publishing only target-live aggregate counts.

    Invalid release/export/consensus inputs reject the audit. Valid decisions
    without exact blind provenance count as invalid, rather than disappearing.
    Neither incomplete nor failed blind provenance is a CLI execution error.
    """
    root = Path(data_dir).resolve()
    packets = load_release(root)
    if LIVE not in packets:
        raise ValueError('Missing validation live')
    progress = collect_progress(root)
    decisions = _human_decisions(root, packets)[LIVE]
    packet = packets[LIVE]
    identity = next(live for live in progress['lives'] if live['live_id'] == LIVE)
    source = root / 'Data_consensus_suggestions' / 'v1' / f'{LIVE}.json'
    if source.resolve() != source:
        raise ValueError('Redirected consensus source')
    raw = source.read_bytes()
    validate_suggestions(packet, strict_json(raw.decode('utf-8-sig')))
    suggestion_sha256 = digest(raw)
    counts = dict(total=len(packet['rows']), missing=0, blind_positive=0,
                  blind_negative=0, blind_uncertain=0, invalid=0)
    for row in packet['rows']:
        decision = decisions.get(row['segment_idx'])
        if decision is None:
            counts['missing'] += 1
        elif not _blind(decision, row, identity, packet, suggestion_sha256):
            counts['invalid'] += 1
        else:
            counts['blind_' + decision['decision']] += 1
    ready = bool(counts['total']) and not any(
        counts[key] for key in ('missing', 'invalid', 'blind_uncertain'))
    return dict(live_id=LIVE, **counts, validation_ready=ready,
                training_eligible=False, limitation=LIMITATION)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args(argv)
    try:
        result = audit(args.data_dir)
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        # Never echo input exceptions: they can contain identities, paths, or
        # information about other lives, even when the whole intake is invalid.
        print(json.dumps({'error': 'Blind validation inputs rejected safely',
                          'validation_ready': False, 'training_eligible': False}))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
