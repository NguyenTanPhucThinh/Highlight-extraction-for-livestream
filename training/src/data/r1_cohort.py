"""Validate the R1 development cohort before either encoder sees it."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from training.src.data.group_generalization import load, TRAIN, SNAPSHOT, INPUT_SHA256
from training.src.data.pilot_intake import SAMPLE, packet


def cohort(root):
    from training.src.data.r1_overlay import overlay
    page = packet(root)
    if page['sample'] != SAMPLE or page['snapshot'] != SNAPSHOT:
        raise ValueError('Pilot changed')
    pilot = {(r['live_id'],r['segment_idx']) for r in page['rows']}
    data = load(root)
    mixed, provenance = overlay(root,data,pilot)
    if (provenance.get('development_fit_only') is not True or
            provenance.get('deployment_approved') is not False or set(mixed) != set(TRAIN)):
        raise ValueError('Unexpected scope')
    binary = {}
    for live in TRAIN:
        binary[live] = []
        for run in mixed[live]:
            for row in run:
                idx,y = row['segment_idx'],row['label']
                if (live,idx) in pilot and y != -1:
                    raise ValueError('Pilot leakage')
                if y in (0,1):
                    binary[live].append((idx,row['text_raw'],y))
    counts = {live:Counter(y for _,_,y in rows) for live,rows in binary.items()}
    if [(counts[l][1],counts[l][0]) for l in TRAIN] != [(3,22),(10,13),(6,19),(7,18),(19,22)]:
        raise ValueError('Wrong R1 cohort')
    manifest = dict(version='train-r1-v1',base_sha256=INPUT_SHA256, snapshot_sha256=SNAPSHOT,
                    input_sha256=sha256(json.dumps(binary,sort_keys=True).encode()).hexdigest(),
                    assisted_n=89,blind_train_n=50,pilot_in_fit=False,silver_used=False,
                    positive=45,negative=94,provenance=provenance)
    if manifest['input_sha256'] != '9c25924deb4d559920191867efb888abf14945742724ff6b67e615c0be062125':
        raise ValueError('Unexpected R1 text, ordering or labels')
    return mixed,manifest


if __name__ == '__main__':
    print(json.dumps(cohort(Path('data').resolve())[1],indent=2,allow_nan=False))
