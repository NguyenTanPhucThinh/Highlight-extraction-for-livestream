"""Fit the all-R1 M9.5 context head without opening pilot decisions."""
from pathlib import Path

import numpy as np

from training.src.data.m2_diagnostic import fit_logistic
from training.src.data.m2_encoder import FrozenEncoder
from training.src.data.m6_experiment import PROTOTYPES, TRAIN, prepare
from training.src.data.m6_models import _features, scaling_params, similarity_columns
from training.src.data.m9_experiment import tag
from training.src.data.m9_models import _weights, predict
from training.src.data.r1_cohort import cohort
from training.src.data.silver_blind import packet as pilot_packet
from training.src.data.train_round import packet as train_packet


def fit(root: Path, folder: Path):
    """Return portable parameters and an independent M9.5 reference scorer.

    ``folder`` is the local highlight-m2 encoder directory. Only pilot sample
    identities are used to exclude held-out rows; their decisions are not read.
    The reference treats its texts as one contiguous previous/current/next run.
    """
    root = Path(root).resolve()
    encoder = FrozenEncoder(folder)
    data, _ = cohort(root)
    pilot = {(r['live_id'], r['segment_idx'])
             for r in pilot_packet(root)['rows']}
    gold, blind = prepare(data, pilot, encoder)
    keys = {(r['live_id'], r['segment_idx'])
            for r in train_packet(root)['rows']}
    tagged, _ = tag(data, gold, blind, keys)
    x = np.concatenate([tagged[live][0] for live in TRAIN])
    y = np.concatenate([tagged[live][1] for live in TRAIN])
    prototypes = np.stack([encoder.encode(group) for group in PROTOTYPES])
    flat = prototypes.reshape(10, 384)
    features = _features(x[:, :, :-1], flat, True)
    mean, scale = scaling_params(features, similarity_columns(flat.shape[1], len(flat)))
    weights, bias = fit_logistic(
        (features - mean) / scale, y, balanced=False,
        row_mass=_weights(y, x[:, 1, -1], x[:, 0, -1], hierarchical=True))
    params = dict(prototypes=flat.copy(), mean=mean, scale=scale,
                  weights=weights, bias=np.asarray(bias))

    def reference(texts: list[str]) -> list[float]:
        vectors = encoder.encode(texts)
        if not len(vectors):
            return []
        query = np.zeros((len(vectors), 3, 385), dtype=np.float64)
        query[:, 1, :-1] = vectors
        query[1:, 0, :-1] = vectors[:-1]
        query[:-1, 2, :-1] = vectors[1:]
        return predict(x, y, query, prototypes)['M9.5']

    return params, reference
