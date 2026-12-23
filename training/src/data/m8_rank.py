"""Training-local, group-balanced pairwise logistic ranking on frozen vectors."""
import numpy as np

NAMES = ('M8.1', 'M8.2')


def _validate(x, y, z):
    try:
        x, y, z = (np.asarray(a, dtype=np.float64) for a in (x, y, z))
    except (TypeError, ValueError) as exc:
        raise ValueError('Invalid M8 inputs') from exc
    if (x.ndim != 3 or x.shape[1] != 3 or x.shape[2] < 2
            or z.ndim != 3 or z.shape[1:] != x.shape[1:]
            or y.shape != (len(x),) or set(y) != {0, 1}
            or not np.isfinite(x[:, :2, -1]).all()):
        raise ValueError('Invalid M8 inputs')
    groups = x[:, 1, -1].copy(), x[:, 0, -1].copy()
    # Strip metadata before checking norms or constructing any model features.
    x, z = x[:, :, :-1], z[:, :, :-1]
    for vectors in (x, z):
        zero = np.all(vectors == 0, axis=-1)
        norms = np.linalg.norm(vectors, axis=-1)
        if (not np.isfinite(vectors).all()
                or not np.all(np.isclose(norms, 1, atol=1e-5) | zero)
                or np.any(zero[:, 1])):
            raise ValueError('Embeddings must be unit length; only neighbors may be zero')
    return x, y, z, groups


def _runs(y, groups):
    lives, runs = groups
    result = []
    for live in np.unique(lives):
        valid = []
        for run in np.unique(runs[lives == live]):
            mask = (lives == live) & (runs == run)
            positive = np.flatnonzero(mask & (y == 1))
            negative = np.flatnonzero(mask & (y == 0))
            if len(positive) and len(negative):
                valid.append((positive, negative))
        if valid:
            result.append(valid)
    if not result:
        raise ValueError('M8 requires a run containing both classes within one live')
    return result


def _context(vectors):
    adjacent = vectors[:, (0, 2), :]
    count = np.count_nonzero(np.any(adjacent != 0, axis=-1), axis=1)
    return adjacent.sum(axis=1) / np.maximum(count, 1)[:, None]


def _sigmoid(values):
    return np.exp(-np.logaddexp(0, -values))


def _fit(train, y, query, runs):
    weights = np.zeros(train.shape[1])
    for _ in range(150):
        gradient = .01 * weights
        for live in runs:
            for positive, negative in live:
                # Factor the pair gradient without allocating a pairs-by-d matrix.
                p, n = train[positive], train[negative]
                margins = (p @ weights)[:, None] - (n @ weights)[None, :]
                residual = _sigmoid(-margins)
                pair_gradient = (residual.sum(axis=1) @ p
                                 - residual.sum(axis=0) @ n)
                gradient -= pair_gradient / (len(runs) * len(live) * residual.size)
        weights -= gradient
    midpoint = (train[y == 0].mean(axis=0) + train[y == 1].mean(axis=0)) / 2
    return _sigmoid((query - midpoint) @ weights).tolist()


def predict(x, y, z):
    """Return M8.1 current-only and M8.2 current-plus-context probabilities.

    Inputs have shape (rows, 3, embedding_dimension + 1), ordered previous,
    current, next. Training current metadata is a numeric live ID; previous
    metadata is a run ID. All query metadata and next metadata are ignored.
    Context averages available neighbors (zero when neither is available).
    Only positive-minus-negative pairs in the same live and run are fitted.
    Each eligible live has equal weight, each eligible run within it equal
    weight, and each pair within a run equal weight. No eligible pairs raises
    ValueError. Scores use the unweighted training class-centroid midpoint as
    origin, with 150 full-batch steps, learning rate 1, L2 .01, and no bias.
    """
    x, y, z, groups = _validate(x, y, z)
    runs = _runs(y, groups)
    current, query = x[:, 1], z[:, 1]
    return {
        'M8.1': _fit(current, y, query, runs),
        'M8.2': _fit(np.concatenate((current, _context(x)), axis=1), y,
                       np.concatenate((query, _context(z)), axis=1), runs),
    }
