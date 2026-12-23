"""Train-only, deterministic CPU baselines for Stage 2C diagnostics.

No files are read or written. Callers own split selection and evaluation.
M0 is a binary rule score (0.0/1.0), not a calibrated probability: any of the
seven documented phrases matches after lowercasing and whitespace collapse,
with Unicode word boundaries at both ends. No synonyms or accent folding.
M1 uses the review model's features, not its optimization configuration.
"""
from __future__ import annotations

from collections import Counter
import math
import re

from training.src.data.active_review import SparseReviewModel


_RULE_PHRASES = (
    'có tác dụng', 'có khả năng', 'giúp', 'chống', 'mình thử',
    'mọi người nhìn', 'trước và sau',
)
_RULE = re.compile(r'(?<!\w)(?:' + '|'.join(map(re.escape, _RULE_PHRASES)) + r')(?!\w)')


class DiagnosticModel(SparseReviewModel):
    """Indexed sparse TF-IDF logistic model with optional train-only weighting.

    Minimize mean(sample_weight * binary_log_loss) + 0.01/2 * ||w||^2.
    Balanced weights are n_train / (2 * train_class_count), so their mean is 1.
    The intercept is unpenalized; 150 full-batch steps use learning rate 1.
    """

    def __init__(self, class_weight: str | None = None):
        if class_weight not in (None, 'balanced'):
            raise ValueError('class_weight must be None or balanced')
        super().__init__(l2=0.01, learning_rate=1.0, steps=150)
        self.class_weight = class_weight
        self.class_weights = {}
        self.feature_indices = {}

    def _indexed_vector(self, text: str) -> list[tuple[int, float]]:
        return [(self.feature_indices[key], value)
                for key, value in self._vector(text).items()]

    def fit(self, texts: list[str], labels: list[int]):
        self.fitted = False
        if (len(texts) != len(labels) or not labels
                or any(type(label) is not int or label not in (0, 1) for label in labels)
                or set(labels) != {0, 1}):
            raise ValueError('Aligned two-class training data required')
        frequencies = Counter()
        for text in texts:
            frequencies.update(self._counts(text).keys())
        self.idf = {key: math.log((1 + len(texts)) / (1 + frequencies[key])) + 1
                    for key in sorted(frequencies)}
        if not self.idf:
            raise ValueError('Empty training vocabulary')
        self.feature_indices = {key: index for index, key in enumerate(self.idf)}
        vectors = [self._indexed_vector(text) for text in texts]
        counts = Counter(labels)
        self.class_weights = {
            label: len(labels) / (2 * counts[label]) if self.class_weight else 1.0
            for label in (0, 1)
        }
        scales = [self.class_weights[label] / len(labels) for label in labels]
        self.weights = [0.0] * len(self.idf)
        self.bias = 0.0
        for _ in range(self.steps):
            gradient = [self.l2 * weight for weight in self.weights]
            bias_gradient = 0.0
            for vector, label, scale in zip(vectors, labels, scales):
                logit = self.bias + sum(self.weights[index] * value
                                        for index, value in vector)
                error = (self._sigmoid(logit) - label) * scale
                bias_gradient += error
                for index, value in vector:
                    gradient[index] += error * value
            for index, value in enumerate(gradient):
                self.weights[index] -= self.learning_rate * value
            self.bias -= self.learning_rate * bias_gradient
        self.fitted = True
        return self

    def predict_proba(self, texts: list[str]) -> list[float]:
        """Transform only; evaluation text cannot change fitted state."""
        if not self.fitted:
            raise ValueError('Diagnostic model not fitted')
        return [self._sigmoid(self.bias + sum(self.weights[index] * value
                                             for index, value in self._indexed_vector(text)))
                for text in texts]


def predict(train_texts: list[str], train_labels: list[int],
            eval_texts: list[str]) -> dict[str, list[float]]:
    """Return aligned M0, M1, M1_balanced positive scores, fitting on train only.

    Both training classes and a nonempty training vocabulary are required.
    Evaluation labels are neither accepted nor consulted.
    """
    plain = DiagnosticModel().fit(train_texts, train_labels)
    balanced = DiagnosticModel('balanced').fit(train_texts, train_labels)
    return {
        'M0': [float(bool(_RULE.search(' '.join(text.lower().split()))))
               for text in eval_texts],
        'M1': plain.predict_proba(eval_texts),
        'M1_balanced': balanced.predict_proba(eval_texts),
    }
