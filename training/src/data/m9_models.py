"""Source-aware M9 baselines over frozen M6.4 context features."""
import numpy as np

from training.src.data.m6_models import _features, _scaled, _validate, similarity_columns

NAMES = ('M9.2', 'M9.4', 'M9.5')


def _weights(y, source, live, hierarchical=False):
    """Give each class half the mass, then distribute within that class."""
    weights = np.zeros(len(y), dtype=np.float64)
    for label in (0, 1):
        rows = y == label
        if not hierarchical:
            raw = np.where(source[rows] == 0, .25, 1.)
            weights[rows] = .5 * raw / raw.sum()
            continue
        sources = np.unique(source[rows])
        for origin in sources:
            group = rows & (source == origin)
            lives = np.unique(live[group])
            for identity in lives:
                members = group & (live == identity)
                weights[members] = .5 / len(sources) / len(lives) / members.sum()
    return weights


def _logistic(train, labels, query, scale):
    from training.src.data.m2_diagnostic import fit_logistic, score_logistic
    params = fit_logistic(train, labels, balanced=False, row_mass=scale)
    return score_logistic(query, *params)


def predict(x, y, z, prototypes):
    """Return M9.2/4/5 probabilities, with training-local M6.4 scaling.

    x and z are [row, previous/current/next, embedding plus one tag].
    Training tags store live index at previous and source (0 assisted, 1 blind)
    at current. All three tag coordinates are excluded from model features.
    Prototypes are untagged unit embeddings, as in M6.
    M9.2 fits blind rows only; both classes must exist in that subset.
    """
    try:
        x, z = (np.asarray(a, dtype=np.float64) for a in (x, z))
    except (TypeError, ValueError) as exc:
        raise ValueError('Invalid M9 inputs') from exc
    if (x.ndim != 3 or x.shape[1] != 3 or x.shape[2] < 2
            or z.ndim != 3 or z.shape[1:] != x.shape[1:]
            or not np.isfinite(x).all() or not np.isfinite(z).all()):
        raise ValueError('Invalid M9 inputs')
    live, source = x[:, 0, -1], x[:, 1, -1]
    if (not np.all((live >= 0) & (live == np.floor(live)))
            or not np.all(np.isin(source, (0, 1)))):
        raise ValueError('Invalid M9 training metadata')
    x, y, z, flat = _validate(x[:, :, :-1], y, z[:, :, :-1], prototypes)
    blind = source == 1
    if set(y[blind]) != {0, 1}:
        raise ValueError('M9.2 requires both classes among blind rows')
    d, p = x.shape[2], len(flat)
    columns = similarity_columns(d, p)
    features, query = _features(x, flat, True), _features(z, flat, True)
    result = {}
    for name in NAMES:
        keep = blind if name == 'M9.2' else np.ones(len(y), dtype=bool)
        train, scaled_query = _scaled(features[keep], query, columns)
        labels = y[keep]
        if name == 'M9.2':
            scale = .5 / np.where(labels == 1, labels.sum(), len(labels) - labels.sum())
        else:
            scale = _weights(y, source, live, hierarchical=name == 'M9.5')
        result[name] = _logistic(train, labels, scaled_query, scale)
    return result
