"""Fold-local pilot baselines; callers own splits and supply training labels only."""
from training.src.data import diagnostic_models, m2_diagnostic
from training.src.data.m2_encoder import FrozenEncoder


def predict(fit: list[tuple[str, int]], query: list[str],
            encoder: FrozenEncoder) -> dict[str, list[float]]:
    """Return M0/M1/M2 scores in query order without fitting on query text."""
    texts = [text for text, _ in fit]
    labels = [label for _, label in fit]
    result = diagnostic_models.predict(texts, labels, query)
    train_vectors = encoder.encode(texts)
    query_vectors = encoder.encode(query)
    for name in ('M2', 'M2_balanced'):
        result[name] = m2_diagnostic.logistic(
            train_vectors, labels, query_vectors, name == 'M2_balanced')
    return result
