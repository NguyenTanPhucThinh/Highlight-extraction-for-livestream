"""Read-only, pinned R1 labels for development fitting, never evaluation gold."""
from copy import deepcopy
from hashlib import sha256

from training.src.data import pilot_validation, train_round
from training.src.data.group_generalization import SNAPSHOT, TRAIN

EXPORT_NAME = 'train-blind-r1-1797536801985.json'
EXPORT_SHA256 = '12167650fc7376047485e29d3d3d214051861e9e026986ff76e725a568acad9b'
SAMPLE_SHA256 = 'aa848c98c787098066fd3936150e3dc3d58d61f298341ccb3f00839f844e0f60'


def overlay(root, data, pilot_keys):
    """Return an independent grouped copy and provenance; leave uncertain rows masked.

    ``root`` is the data directory and ``data`` is group_generalization.load(root).
    Only the pinned complete blind R1 export is accepted. No files are written.
    """
    raw = (root / 'Data_reports' / EXPORT_NAME).read_bytes()
    digest = sha256(raw).hexdigest()
    if digest != EXPORT_SHA256:
        raise ValueError('Unexpected R1 export hash')
    packet = train_round.packet(root)
    if packet['snapshot'] != SNAPSHOT or packet['sample'] != SAMPLE_SHA256:
        raise ValueError('Unexpected R1 snapshot or sample hash')
    decisions = pilot_validation.validate(raw, packet)
    if set(decisions) & set(pilot_keys):
        raise ValueError('R1 overlaps blind pilot')
    if set(data) != set(TRAIN):
        raise ValueError('Invalid training groups')
    copied = deepcopy(data)
    inventory = {}
    for live in TRAIN:
        for block in copied[live]:
            for row in block:
                key = live, row['segment_idx']
                if row['live_id'] != live or key in inventory:
                    raise ValueError('Invalid or duplicate training row')
                inventory[key] = row
    for sample in packet['rows']:
        key = sample['live_id'], sample['segment_idx']
        row = inventory.get(key)
        if (row is None or type(row['label']) is not int or row['label'] != -1
                or row['text_raw'] != sample['text']):
            raise ValueError('R1 requires matching originally unlabeled rows')
    counts = {live: dict(positive=0, negative=0, uncertain=0, applied=0) for live in TRAIN}
    for key, decision in decisions.items():
        counts[key[0]][decision] += 1
        if decision != 'uncertain':
            inventory[key]['label'] = int(decision == 'positive')
            counts[key[0]]['applied'] += 1
    manifest = dict(base_snapshot_sha256=SNAPSHOT, export_name=EXPORT_NAME,
                    export_sha256=digest, sample_sha256=packet['sample'], per_live=counts,
                    development_fit_only=True, deployment_approved=False)
    return copied, manifest
