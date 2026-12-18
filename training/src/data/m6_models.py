"""Frozen-vector M6 baselines with strictly training-local feature scaling."""
import numpy as np

from training.src.data.m2_diagnostic import logistic

NAMES = ('M6.1', 'M6.2', 'M6.3', 'M6.4')


def _validate(x, y, z, prototypes):
    try:
        x, y, z, prototypes = (np.asarray(a, dtype=np.float64)
                                for a in (x, y, z, prototypes))
    except (TypeError, ValueError) as exc:
        raise ValueError('Invalid M6 inputs') from exc
    if (x.ndim != 3 or x.shape[1] != 3 or x.shape[2] == 0
            or z.ndim != 3 or z.shape[1:] != x.shape[1:]
            or y.shape != (len(x),) or set(y) != {0, 1}
            or prototypes.ndim != 3 or prototypes.shape[0] != 2
            or prototypes.shape[1] == 0 or prototypes.shape[2] != x.shape[2]
            or not all(np.isfinite(a).all() for a in (x, y, z, prototypes))):
        raise ValueError('Invalid M6 inputs')
    for vectors in (x, z):
        norms = np.linalg.norm(vectors, axis=-1)
        zero = np.all(vectors == 0, axis=-1)
        if (not np.all(np.isclose(norms, 1, atol=1e-5) | zero)
                or np.any(zero[:, 1])):
            raise ValueError('Embeddings must be unit length; only neighbors may be zero')
    if not np.all(np.isclose(np.linalg.norm(prototypes, axis=-1), 1, atol=1e-5)):
        raise ValueError('Prototypes must be unit length')
    return x, y, z, prototypes.reshape(-1, x.shape[2])


def _context(vectors):
    adjacent = vectors[:, (0, 2), :]
    counts = np.count_nonzero(np.any(adjacent != 0, axis=-1), axis=1)
    return adjacent.sum(axis=1) / np.maximum(counts, 1)[:, None]


def _features(vectors, prototypes, context):
    current = vectors[:, 1, :]
    parts = [current, current @ prototypes.T]
    if context:
        adjacent = _context(vectors)
        norms = np.linalg.norm(adjacent, axis=1, keepdims=True)
        unit = np.divide(adjacent, norms, out=np.zeros_like(adjacent), where=norms != 0)
        parts.extend((adjacent, unit @ prototypes.T))
    return np.concatenate(parts, axis=1)


def similarity_columns(d, p, context=True):
    columns = list(range(d, d + p))
    if context:
        columns.extend(range(2 * d + p, 2 * d + 2 * p))
    return columns


def scaling_params(train, columns):
    """Fit train-only scaling; leave embedding coordinates unchanged."""
    mean = np.zeros(train.shape[1])
    scale = np.ones(train.shape[1])
    mean[columns] = train[:, columns].mean(axis=0)
    std = train[:, columns].std(axis=0)
    scale[columns] = np.where(std > 1e-12, std, 1.)
    return mean, scale


def _scaled(train, query, columns):
    mean, scale = scaling_params(train, columns)
    return (train - mean) / scale, (query - mean) / scale


def predict(x, y, z, prototypes):
    """Return M6 probabilities for normalized [previous, current, next] vectors.

    Prototype columns are negative first, positive second. M6.3/4 standardize
    prototype similarities using training statistics only. Context is the mean of
    available adjacent embeddings; its prototype similarities use cosine.
    Missing or cancelling context contributes zeros. No query data is fitted.
    """
    x, y, z, flat = _validate(x, y, z, prototypes)
    k = len(flat) // 2
    similarities = z[:, 1] @ flat.T
    margin = similarities[:, k:].mean(axis=1) - similarities[:, :k].mean(axis=1)
    result = {'M6.1': (1 / (1 + np.exp(-10 * margin))).tolist()}

    cosine = z[:, 1] @ x[:, 1].T
    # Stable sorting makes ties deterministic in training-row order.
    nearest = np.argsort(-cosine, axis=1, kind='stable')[:, :min(5, len(x))]
    logits = np.take_along_axis(cosine, nearest, axis=1) / .1
    weights = np.exp(logits - logits.max(axis=1, keepdims=True))
    result['M6.2'] = ((weights * y[nearest]).sum(axis=1) / weights.sum(axis=1)).tolist()
    for name, context in (('M6.3', False), ('M6.4', True)):
        d, p = x.shape[2], len(flat)
        columns = similarity_columns(d, p, context)
        train, query = _scaled(_features(x, flat, context), _features(z, flat, context), columns)
        result[name] = logistic(train, y, query, balanced=True)
    return result
