"""Frozen multilingual encoder + fold-local LR. Never trains on validation/test."""
import argparse
import json
from pathlib import Path

from training.src.data.review_diagnostic import diagnose

NAMES = ('M2', 'M2_balanced')


def fit_logistic(train, labels, balanced, *, row_mass=None):
    import numpy as np
    x = np.asarray(train, dtype=np.float64)
    y = np.asarray(labels, dtype=np.float64)
    if (x.ndim != 2 or y.shape != (len(x),)
            or set(y) != {0, 1} or not np.isfinite(x).all()):
        raise ValueError('Invalid diagnostic inputs')
    weights = np.zeros(x.shape[1])
    bias = 0.
    scale = np.full(len(y), 1 / len(y))
    if row_mass is not None:
        scale = np.asarray(row_mass, dtype=np.float64)
        if (balanced or scale.shape != y.shape or not np.isfinite(scale).all()
                or np.any(scale < 0) or not np.isclose(scale.sum(), 1.)):
            raise ValueError('Invalid row mass')
    elif balanced:
        scale = .5 / np.where(y == 1, y.sum(), len(y) - y.sum())
    for _ in range(150):
        error = (1 / (1 + np.exp(-(x @ weights + bias))) - y) * scale
        weights -= x.T @ error + .01 * weights
        bias -= error.sum()
    return weights, bias


def score_logistic(query, weights, bias):
    import numpy as np
    z = np.asarray(query, dtype=np.float64)
    if z.ndim != 2 or z.shape[1] != len(weights) or not np.isfinite(z).all():
        raise ValueError('Invalid diagnostic inputs')
    return (1 / (1 + np.exp(-(z @ weights + bias)))).tolist()


def logistic(train, labels, query, balanced):
    return score_logistic(query, *fit_logistic(train, labels, balanced))


def run(root, encoder):
    # Cache only independent, frozen vectors in process; no classifier state crosses folds.
    cache = {}

    def predict(texts, labels, query):
        missing = list(dict.fromkeys(t for t in texts + query if t not in cache))
        if missing:
            cache.update(zip(missing, encoder.encode(missing), strict=True))
        x, z = [cache[t] for t in texts], [cache[t] for t in query]
        return {name: logistic(x, labels, z, name == 'M2_balanced') for name in NAMES}

    result = diagnose(root, predict, models=NAMES)
    result.update(encoder='sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2',
                  revision='e8f8c211226b894fcb81acc59f3b34ba3efd5f42', backend='onnx-quint8-avx2-cpu',
                  pooling='mean-l2', max_tokens=128, l2=.01, steps=150, learning_rate=1)
    return result


if __name__ == '__main__':
    from training.src.data.m2_encoder import FrozenEncoder
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    parser.add_argument('--encoder-dir', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.data_dir, FrozenEncoder(args.encoder_dir)), indent=2, allow_nan=False))
