"""Read-only, stdlib inputs for downstream Spark interval joins.

All scoped transcript rows survive, including unreviewed and out-of-product rows.
Reference highlights and legacy positives are provenance, not fitted labels.
Product rows describe intervals: a returning product has more than one row.
No splitting, fitting, media probing, or Parquet writing occurs here.
"""
from __future__ import annotations

import math
from pathlib import Path
import unicodedata

from training.src.data.active_review import _human_decisions
from training.src.data.prepare import strict_json
from training.src.data.review import load_release
from training.src.data.review_progress import collect_progress


def _text(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'Invalid {field}')
    return value


def _time(value: object) -> float:
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError('Invalid nonnegative finite time')
    return float(value)


def _bounds(interval: dict) -> dict:
    start, end = interval['start_idx'], interval['end_idx']
    if type(start) is not int or type(end) is not int or not 0 <= start <= end:
        raise ValueError('Invalid interval indices')
    left, right = _time(interval['start_sec']), _time(interval['end_sec'])
    if left >= right:
        raise ValueError('Invalid interval times')
    return dict(start_idx=start, end_idx=end, start_sec=left, end_sec=right)


def tables(root: Path) -> dict[str, list[dict]]:
    """Validate the release and exports, returning four deterministic input tables.

    ``root`` is the data directory, not the repository or release directory.
    Inclusive index intervals are retained verbatim, even across quarantined
    indices. Unknown interval types and same-type overlaps fail closed.
    Review mode comes from structured review notes, or is ``unknown`` for
    legacy free-text notes. This does not certify independent blind review.
    Annotation version is the export's version, not the original annotation.
    """
    root = Path(root).resolve()
    packets = load_release(root)
    progress = collect_progress(root)
    decisions = _human_decisions(root, packets)
    summaries = {live['live_id']: live for live in progress['lives']}
    result = {name: [] for name in ('segments', 'products', 'highlights', 'reviews')}
    for live, packet in sorted(packets.items()):
        _text(live, 'live_id')
        products = {}
        for product in packet['products']:
            key = _text(product['product_id'], 'product_id')
            if key in products:
                raise ValueError('Duplicate product metadata')
            products[key] = _text(product['name'], 'product name')
        intervals = {'product': [], 'highlight': []}
        for interval in packet['intervals']:
            kind = interval['type']
            if kind not in intervals:
                raise ValueError('Unknown interval type')
            bounds = _bounds(interval)
            intervals[kind].append((bounds, interval))
        used_products = set()
        for kind, values in intervals.items():
            values.sort(key=lambda pair: (pair[0]['start_idx'], pair[0]['end_idx']))
            previous = None
            for number, (bounds, interval) in enumerate(values):
                if previous is not None and (bounds['start_idx'] <= previous['end_idx']
                                             or bounds['start_sec'] < previous['end_sec']):
                    raise ValueError(f'Overlapping {kind} intervals')
                previous = bounds
                if kind == 'product':
                    key = interval.get('product_id')
                    if not isinstance(key, str) or key not in products:
                        raise ValueError('Unknown product reference')
                    used_products.add(key)
                    result['products'].append(dict(live_id=live, product_id=key,
                                                   product_name=products[key], **bounds))
                else:
                    result['highlights'].append(dict(live_id=live,
                        highlight_id=f'{live}:highlight:{bounds["start_idx"]}:{bounds["end_idx"]}',
                        **bounds))
        if used_products != set(products):
            raise ValueError('Unreferenced product metadata')
        seen = set()
        for row in sorted(packet['rows'], key=lambda row: row['segment_idx']):
            idx = row['segment_idx']
            if type(idx) is not int or idx < 0 or idx in seen or row['live_id'] != live:
                raise ValueError('Invalid segment identity')
            seen.add(idx)
            start, end = _time(row['start']), _time(row['end'])
            if start >= end:
                raise ValueError('Invalid segment times')
            raw = _text(row['text'], 'text')
            if type(row['legacy_positive']) is not bool:
                raise ValueError('Invalid legacy positive')
            result['segments'].append(dict(live_id=live, segment_idx=idx,
                start_sec=start, end_sec=end, duration_sec=end - start,
                text_raw=raw, text_normalized=' '.join(unicodedata.normalize('NFC', raw).split()),
                context_run_id=_text(row['context_run_id'], 'context_run_id'),
                transcript_version=_text(row['transcript_version'], 'transcript_version'),
                annotation_version=_text(row['annotation_version'], 'annotation_version'),
                audio_available=False, video_available=False,
                legacy_positive=row['legacy_positive']))
        summary = summaries[live]
        for idx, decision in sorted(decisions[live].items()):
            if idx not in seen:
                raise ValueError('Unknown review segment')
            status = decision['decision']
            mode = 'unknown'
            try:
                metadata = strict_json(decision['notes'].split('\n', 1)[0])
            except ValueError:
                metadata = None
            if isinstance(metadata, dict) and 'review_mode' in metadata:
                mode = metadata['review_mode']
                if mode not in ('blind', 'ai_assisted'):
                    raise ValueError('Unknown review mode')
                # Export identity/version are authoritative; notes may retain
                # an earlier reviewer spelling from a resumed browser session.
                expected = dict(annotation_source='human_reviewed',
                                manifest_sha256=packet['manifest_sha256'])
                if any(metadata.get(key) != value for key, value in expected.items()):
                    raise ValueError('Conflicting review metadata')
            result['reviews'].append(dict(live_id=live, segment_idx=idx,
                label={'positive': 1, 'negative': 0, 'uncertain': -2}[status],
                review_status=status, annotation_source='human_reviewed',
                review_mode=mode,
                review_annotation_version=_text(summary['annotation_version'], 'review annotation version')))
        if len(decisions[live]) != summary['reviewed']:
            raise ValueError('Review inventory changed during construction')
    return result
