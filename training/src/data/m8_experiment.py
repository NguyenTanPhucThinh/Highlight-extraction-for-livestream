"""M8: group tags for training pairs only; never feed tags to score features."""
import json
import os
from pathlib import Path
from training.src.data.group_generalization import TRAIN
from training.src.data.m2_encoder import FrozenEncoder, ARTIFACT_SHA256


def tag_groups(data,gold,blind):
    import numpy as np
    tagged, queries, counts = {}, {}, {}
    for i,live in enumerate(TRAIN):
        x,y = gold[live]
        z,keys = blind[live]
        rows = []
        counts[live] = 0
        for j,run in enumerate(data[live]):
            binary = [r['label'] for r in run if r['label'] in (0,1)]
            counts[live] += binary.count(0)*binary.count(1)
            rows.extend((j,t) for t in binary)
        if [t for _,t in rows] != y.tolist():
            raise ValueError('Unexpected training order')
        tagged_x = np.pad(x,((0,0),(0,0),(0,1)))
        tagged_x[:,0,-1] = [j for j,_ in rows]
        tagged_x[:,1,-1] = i
        tagged[live] = tagged_x,y
        queries[live] = np.pad(z,((0,0),(0,0),(0,1))),keys
    if list(counts.values()) != [1,21,11,7,306]:
        raise ValueError('Unexpected R1 pair inventory')
    return tagged,queries,counts


def run(root,folder):
    from training.src.data.m6_experiment import run_encoder
    return run_encoder(root,FrozenEncoder(folder),ARTIFACT_SHA256,r1=True,ranking=True)


if __name__ == '__main__':
    print(json.dumps(run(Path('data'),Path(os.environ['LOCALAPPDATA'])/'highlight-m2'),
                     indent=2,allow_nan=False))
