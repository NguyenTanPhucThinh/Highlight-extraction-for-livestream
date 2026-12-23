"""Validate complete blind pilot exports without reading data or training models."""
from collections import Counter
from hashlib import sha256
import json

from training.src.data.m3_inputs import TRAIN


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate JSON key')
        result[key] = value
    return result


def _constant(value):
    raise ValueError(f'Invalid JSON constant: {value}')


def _fields(value, fields):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError('Unexpected object fields')


def _key(row):
    live, idx = row['live_id'], row['segment_idx']
    if type(live) is not str or live not in TRAIN or type(idx) is not int or idx < 0:
        raise ValueError('Invalid training segment key')
    return live, idx


def validate(raw: bytes, packet: dict) -> dict:
    """Return key-to-decision mappings for a complete, matching blind export.

    The caller supplies the original packet; its sample digest is recomputed
    using silver_blind's serialization. Neither input is modified. All malformed
    exports or packets raise ValueError, including partial browser saves.
    """
    _fields(packet, ('rows', 'snapshot', 'sample'))
    rows = packet['rows']
    if type(rows) is not list or len(rows) != 50:
        raise ValueError('Expected fifty packet rows')
    if type(packet['snapshot']) is not str or not packet['snapshot']:
        raise ValueError('Invalid snapshot')
    expected = set()
    for row in rows:
        _fields(row, ('live_id', 'segment_idx', 'text', 'before', 'after'))
        key = _key(row)
        if key in expected or any(type(row[k]) is not str for k in ('text', 'before', 'after')):
            raise ValueError('Invalid or duplicate packet row')
        expected.add(key)
    if Counter(live for live, _ in expected) != Counter({live: 10 for live in TRAIN}):
        raise ValueError('Expected ten rows per training live')
    sample = sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
    if type(packet['sample']) is not str or packet['sample'] != sample:
        raise ValueError('Packet sample digest mismatch')
    if type(raw) is not bytes:
        raise ValueError('Expected JSON bytes')
    try:
        document = json.loads(raw.decode('utf-8'), object_pairs_hook=_object,
                              parse_constant=_constant)
    except (UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        raise ValueError('Invalid JSON export') from exc
    _fields(document, ('sample', 'snapshot', 'review_mode', 'training_eligible', 'decisions'))
    if (type(document['sample']) is not str or document['sample'] != sample
            or type(document['snapshot']) is not str or document['snapshot'] != packet['snapshot']
            or type(document['review_mode']) is not str or document['review_mode'] != 'blind'
            or document['training_eligible'] is not False):
        raise ValueError('Export provenance mismatch')
    decisions = document['decisions']
    if type(decisions) is not list or len(decisions) != 50:
        raise ValueError('Expected fifty decisions')
    result = {}
    for row in decisions:
        _fields(row, ('live_id', 'segment_idx', 'decision'))
        key = _key(row)
        decision = row['decision']
        if (key not in expected or key in result or type(decision) is not str
                or decision not in ('positive', 'negative', 'uncertain')):
            raise ValueError('Invalid or duplicate decision')
        result[key] = decision
    if set(result) != expected:
        raise ValueError('Decision keys do not match packet')
    return result
