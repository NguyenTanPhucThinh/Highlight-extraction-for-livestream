"""Source-weighted R1 context diagnostics on two frozen encoders."""
import json
import os
from pathlib import Path

from training.src.data.m6_experiment import TRAIN, grouped, run_encoder
from training.src.data.m2_encoder import FrozenEncoder, ARTIFACT_SHA256
from training.src.data.m7_artifacts import SHA256
from training.src.data.m7_encoder import E5Encoder
from training.src.data.train_round import packet


def tag(data,gold,blind,keys):
    import numpy as np
    tagged,queries = {},{}
    for i,live in enumerate(TRAIN):
        x,y = gold[live]
        z,ids = blind[live]
        rows = [r for run in data[live] for r in run if r['label'] in (0,1)]
        source = [(live,r['segment_idx']) in keys for r in rows]
        if (sum(source) != 10 or keys.intersection(ids)
                or [r['label'] for r in rows] != y.tolist()):
            raise ValueError('Invalid source grouping')
        features = np.pad(x,((0,0),(0,0),(0,1)))
        features[:,0,-1] = i
        features[:,1,-1] = source
        tagged[live] = features,y
        queries[live] = np.pad(z,((0,0),(0,0),(0,1))),ids
    return tagged,queries


def evaluate(root,data,gold,blind,labels,protos):
    from training.src.data.m9_models import predict
    keys = {(r['live_id'],r['segment_idx']) for r in packet(root)['rows']}
    train,queries = tag(data,gold,blind,keys)
    result = grouped(train,queries,labels,lambda x,y,z:predict(x,y,z,protos),
                     names=('M9.2','M9.4','M9.5'),trace=True)
    for fold in result['folds'].values():
        fold['fit_n_by_head'] = {'M9.2':40,'M9.4':fold['fit_n'],'M9.5':fold['fit_n']}
    return result


def run(root,folder):
    import torch
    torch.set_num_threads(2)
    torch.backends.cuda.matmul.allow_tf32 = False
    mini = run_encoder(root,FrozenEncoder(folder/'highlight-m2'),ARTIFACT_SHA256,r1=True,experiment=evaluate)
    e5 = run_encoder(root,E5Encoder(folder/'highlight-e5-small-v1',device='cuda'),SHA256,r1=True,experiment=evaluate)
    return dict(primary_head='M9.4',primary_threshold=.5,deployment_approved=False,
                minilm_cpu=mini,e5_small_cuda=e5)


if __name__ == '__main__':
    print(json.dumps(run(Path('data'),Path(os.environ['LOCALAPPDATA'])),indent=2,allow_nan=False))
