"""Offline two-stage decision replay on pinned out-of-fold scores only."""
from hashlib import sha256
import json
from pathlib import Path
from training.src.data.review_diagnostic import metrics, TRAIN

PINS = {
    'm8-development-v1.json': 'eed2b8cebaffcbaceddc6a7e25ddfffd2990fa9cdc11b0b9202ed4a7b7db8ebf',
    'm9-development-v1.json': 'a1f7e81a825c57c9060d5957c92d263fbccd91270ed53ed416e159abbde5bcfb',
}


def cascade(y, first, second, cut1, cut2):
    if not (0 < cut1 <= 1 and 0 < cut2 <= 1) or not len(y):
        raise ValueError('Invalid threshold or empty input')
    result = []
    for truth, a, b in zip(y, first, second, strict=True):
        if truth not in (0, 1) or not (0 <= a <= 1 and 0 <= b <= 1):
            raise ValueError('Invalid truth or score')
        score = b if a >= cut1 else 0.
        result.append((truth, score, int(score >= cut2)))
    return result


def run(folder):
    sources = []
    for name, expected in PINS.items():
        raw = (folder/name).read_bytes()
        if sha256(raw).hexdigest() != expected:
            raise ValueError('Changed score source')
        sources.append(json.loads(raw))
    first, second = sources[0], sources[1]['minilm_cpu']
    for key in ('input_sha256','export_sha256','encoder','cohort'):
        if first[key] != second[key]:
            raise ValueError('Mismatched source')
    rows, counts = [], {}
    for live in TRAIN:
        a, b = first['folds'][live], second['folds'][live]
        x, z = a['audit'], b['audit']
        if (a['fit'] != b['fit'] or live in a['fit'] or x['mixed'] != z['mixed']
                or x['pilot'] != z['pilot'] or len(x['pilot']) != 10):
            raise ValueError('Mismatched fold')
        offset = len(x['mixed'])
        p, q = x['outer']['M8.1'][offset:], z['outer']['M9.5'][offset:]
        c, d = a['thresholds']['M8.1'], b['thresholds']['M9.5']
        out = cascade(x['pilot'], p, q, c, d)
        counts[live] = dict(candidates=sum(s >= c for s in p), selected=sum(t for _,_,t in out))
        rows.extend(out)
    pooled = metrics([(y,t) for y,_,t in rows])
    pooled['ap'] = metrics([(y,s) for y,s,_ in rows])['ap']
    return dict(scope='development_pilot_only',deployment_approved=False,sources=PINS,
                per_live=counts,pooled=pooled)


if __name__ == '__main__':
    print(json.dumps(run(Path('data/Data_reports')),indent=2,allow_nan=False))
