"""Gold-only grouped diagnostic. Pilot is development evaluation only."""
import json
import os
from pathlib import Path
from training.src.data.group_generalization import TRAIN, load, FIXED, INPUT_SHA256
from training.src.data.pilot_intake import intake, verified
from training.src.data.review_diagnostic import metrics

EXPORT = 'e9a28c5679c6d439c91336a1b6e3445f991262954bdafc78ab8a0e193cef51fc'


def split(data, keys, held):
    if held not in TRAIN or set(data) != set(TRAIN):
        raise ValueError('Invalid group')
    fit, query = [], []
    for live in TRAIN:
        for run in data[live]:
            for row in run:
                key = live, row['segment_idx']
                if row['live_id'] != live or (key in keys and row['label'] != -1):
                    raise ValueError('Invalid group or pilot leakage')
                if live == held and key in keys:
                    query.append((key,row['text_raw']))
                elif live != held and row['label'] in (0,1):
                    fit.append((row['text_raw'],row['label']))
    if len(query) != 10 or len(dict(query)) != 10:
        raise ValueError('Invalid held inventory')
    return fit,query


def run(root,folder):
    import torch
    from training.src.data.m4_experiment import embeddings, FrozenEncoder
    from training.src.data.m4_training import train
    from training.src.data.pilot_baselines import predict
    root = root.resolve()
    if intake(root).get('export_sha256') != EXPORT:
        raise ValueError('Wrong pilot version')
    doc = verified(root/'Data_reports/pilot-blind-1797528423332.json',EXPORT)
    labels = {(d['live_id'],d['segment_idx']):int(d['decision']=='positive')
              for d in doc['decisions'] if d['decision'] in ('positive','negative')}
    if len(labels) != 50:
        raise ValueError('Expected fifty binary decisions')
    torch.set_num_threads(2)
    encoder = FrozenEncoder(folder)
    data = load(root)
    vectors = {live:embeddings(encoder, data[live]) for live in TRAIN}
    pooled, folds = {}, {}
    for held in TRAIN:
        fit, query = split(data,labels.keys(),held)
        outputs = predict(fit,[text for _,text in query],encoder)
        runs = [r for live in TRAIN if live != held for r in vectors[live]]
        _,scores,_ = train(runs,vectors[held],balanced=True,device='cpu',seed=363,
                           epochs=4,fixed_epochs=True,window=16,stride=8)
        ids = [(held,r['segment_idx']) for block in data[held] for r in block]
        lookup = dict(zip(ids,scores,strict=True))
        outputs['M4.2'] = [lookup[k] for k,_ in query]
        outputs['always_positive'] = [1.]*len(query)
        folds[held] = dict(fit_n=len(fit),held_n=len(query),positives=sum(labels[k] for k,_ in query))
        for name, values in outputs.items():
            pooled.setdefault(name,[]).extend((labels[k],p) for (k,_),p in zip(query,values,strict=True))
    result = {}
    for name,pairs in pooled.items():
        if len(pairs)!=50:
            raise ValueError('Missing predictions')
        threshold = FIXED if name=='M4.2' else .5
        result[name] = dict(threshold=threshold,**metrics(pairs,threshold))
    return dict(scope='development_train_logo_blind_pilot',deployment_approved=False,
                silver_used=False,pilot_in_fit=False,export_sha256=EXPORT,input_sha256=INPUT_SHA256,
                device='cpu',folds=folds,pooled=result)


if __name__ == '__main__':
    print(json.dumps(run(Path('data'),Path(os.environ['LOCALAPPDATA'])/'highlight-m2'),indent=2,allow_nan=False))
