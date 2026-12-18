"""Deterministic training review sample, isolated from the blind pilot."""
from hashlib import sha256
import json

from training.src.data import silver_blind
from training.src.data.group_generalization import load, TRAIN, SNAPSHOT


def packet(root):
    groups = load(root)
    pilot = {(row['live_id'], row['segment_idx'])
             for row in silver_blind.packet(root)['rows']}
    rows = []
    seen = set()
    for live in TRAIN:
        candidates = []
        for block in groups[live]:
            for i, row in enumerate(block):
                key = (live, row['segment_idx'])
                if key in seen:
                    raise ValueError('Duplicate training row')
                seen.add(key)
                neighbors = block[max(0, i-1):i+2]
                if row['label'] != -1 or any(
                        (live, neighbor['segment_idx']) in pilot for neighbor in neighbors):
                    continue
                candidates.append(dict(
                    live_id=live, segment_idx=row['segment_idx'], text=row['text_raw'],
                    before=block[i-1]['text_raw'] if i else '',
                    after=block[i+1]['text_raw'] if i+1 < len(block) else ''))
        if len(candidates) < 10:
            raise ValueError(f'Need ten missing-label rows in {live}')
        candidates.sort(key=lambda row: (
            sha256(f"365:{live}:{row['segment_idx']}".encode()).hexdigest(),
            row['segment_idx']))
        rows.extend(candidates[:10])
    return dict(rows=rows, snapshot=SNAPSHOT,
                sample=sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest())
