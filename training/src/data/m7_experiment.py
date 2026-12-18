"""M7.1 Small and M7.2 Base encoder comparisons with unchanged M6 heads and folds."""
import argparse
import json
import os
from pathlib import Path

from training.src.data.m6_experiment import run_encoder
from training.src.data.m7_artifacts import MODEL, REVISION, SHA256, BASE_MODEL, BASE_REVISION, BASE_SHA256


def run(root, folder, device='cpu', *, base=False):
    import torch
    from training.src.data.m7_encoder import E5Encoder
    torch.set_num_threads(2)
    torch.backends.cuda.matmul.allow_tf32 = False
    model,rev,hashes = (BASE_MODEL,BASE_REVISION,BASE_SHA256) if base else (MODEL,REVISION,SHA256)
    report = run_encoder(root,E5Encoder(folder,device=device,base=base),hashes,trace=base)
    report.update(experiment='M7.2' if base else 'M7.1',model=model,revision=rev,device=device,
                  max_tokens=128,prefix='query: ',pooling='masked_mean_l2',
                  primary_head='M6.4',primary_threshold=.5)
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--device',choices=['cpu','cuda'],default='cpu')
    parser.add_argument('--base', action='store_true')
    args = parser.parse_args()
    folder = Path(os.environ['LOCALAPPDATA'])/('highlight-e5-base-v1' if args.base else 'highlight-e5-small-v1')
    print(json.dumps(run(Path('data'),folder,args.device,base=args.base),indent=2,allow_nan=False))
