"""Paired R1 retraining: frozen MiniLM CPU and E5 Small CUDA."""
import json
import os
from pathlib import Path

from training.src.data.m6_experiment import run_encoder
from training.src.data.m2_encoder import FrozenEncoder, ARTIFACT_SHA256
from training.src.data.m7_artifacts import SHA256
from training.src.data.m7_encoder import E5Encoder


def run(root, folder):
    import torch
    torch.set_num_threads(2)
    torch.backends.cuda.matmul.allow_tf32 = False
    mini = run_encoder(root,FrozenEncoder(folder/'highlight-m2'),ARTIFACT_SHA256,r1=True)
    e5 = run_encoder(root,E5Encoder(folder/'highlight-e5-small-v1',device='cuda'),SHA256,r1=True)
    for report in (mini,e5):
        for live, fold in report['folds'].items():
            audit = fold['audit']
            if (live in fold['fit'] or fold['fit_n']+len(audit['mixed']) != 139
                    or audit['pilot'] != mini['folds'][live]['audit']['pilot']
                    or audit['mixed'] != mini['folds'][live]['audit']['mixed']):
                raise ValueError('Inconsistent fold')
    return dict(primary_head='M6.4',primary_threshold=.5,deployment_approved=False,
                minilm_cpu=mini,e5_small_cuda=e5)


if __name__ == '__main__':
    print(json.dumps(run(Path('data'),Path(os.environ['LOCALAPPDATA'])),indent=2,allow_nan=False))
