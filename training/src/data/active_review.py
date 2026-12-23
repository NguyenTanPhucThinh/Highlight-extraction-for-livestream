"""Read-only active-review queue, not production training or label generation.

Scores are absolute distances from 0.5 (smaller is more uncertain), not labels.
Word/character vocabularies are fitted only on confirmed human training rows.
Held-out lives are validated for provenance but never fitted or scored.
"""
from __future__ import annotations

import argparse
from collections import Counter, deque
import hashlib
import json
import math
from pathlib import Path
import re

from training.src.data.prepare import strict_json
from training.src.data.review import digest, load_release, validate_decisions
from training.src.data.review_progress import collect_progress


def _human_decisions(data_dir: Path, packets: dict) -> dict:
    """Reuse the progress validator's conflict-checked, deduplicated snapshot.

    Progress intentionally does not publish decisions. Reopen only its validated
    inventory, check the exact bytes, and revalidate against our release snapshot.
    No file ordering, filename, or mtime can choose a conflicting decision.
    """
    progress = collect_progress(data_dir)
    merged = {live: {} for live in packets}
    for export in progress['exports']:
        path = data_dir / 'Data_label_review' / export['path']
        if path.resolve() != path:
            raise ValueError('Redirected export')
        raw = path.read_bytes()
        if digest(raw) != export['sha256']:
            raise ValueError('Export changed during selection')
        document = strict_json(raw.decode('utf-8-sig'))
        live = export['live_id']
        validate_decisions(packets[live], document)
        for decision in document['decisions']:
            idx = decision['segment_idx']
            if idx in merged[live] and merged[live][idx] != decision:
                raise ValueError('Conflicting human decisions')
            merged[live][idx] = decision
    return merged


class SparseReviewModel:
    """Small CPU-only TF-IDF + L2 logistic regression for review prioritization.

    Features: lowercase Unicode word unigrams/bigrams and character 3-5 grams,
    whitespace collapsed, sublinear TF, smoothed IDF, joint L2 row normalization.
    Objective: mean binary log loss + l2/2 * ||weights||^2; bias unpenalized.
    Fixed full-batch gradient descent starts at zero, with no random operations.
    This is a review heuristic, not a production model or calibrated classifier.
    """

    def __init__(self, l2: float = 0.1, learning_rate: float = 0.5, steps: int = 600):
        if not math.isfinite(l2) or l2 <= 0:
            raise ValueError('Positive finite L2 required')
        # Unit-normalized features plus bias give a Hessian bound of 0.5 + l2.
        if not 0 < learning_rate <= 1 / (0.5 + l2) or type(steps) is not int or steps < 1:
            raise ValueError('Invalid gradient descent configuration')
        self.l2 = l2
        self.learning_rate = learning_rate
        self.steps = steps
        self.idf = {}
        self.weights = {}
        self.bias = 0.0
        self.fitted = False

    @staticmethod
    def _counts(text: str) -> Counter:
        text = ' '.join(text.lower().split())
        words = re.findall(r'(?u)\b\w+\b', text)
        counts = Counter(('word', word) for word in words)
        counts.update(('bigram', words[i], words[i + 1]) for i in range(len(words) - 1))
        for size in (3, 4, 5):
            counts.update(('char', text[i:i + size]) for i in range(len(text) - size + 1))
        return counts

    def _vector(self, text: str) -> dict:
        vector = {key: (1 + math.log(count)) * self.idf[key]
                  for key, count in self._counts(text).items() if key in self.idf}
        norm = math.sqrt(sum(value * value for value in vector.values()))
        return {key: value / norm for key, value in vector.items()} if norm else {}

    @staticmethod
    def _sigmoid(value: float) -> float:
        if value >= 0:
            return 1 / (1 + math.exp(-value))
        exp = math.exp(value)
        return exp / (1 + exp)

    def _logit(self, vector: dict) -> float:
        return self.bias + sum(self.weights[key] * value for key, value in vector.items())

    def _objective_gradient(self, vectors: list[dict], labels: list[int]) -> tuple:
        """Stable logistic objective and its analytic full-batch gradient."""
        gradient = {key: self.l2 * weight for key, weight in self.weights.items()}
        loss = self.l2 * sum(w * w for w in self.weights.values()) / 2
        bias_gradient = 0.0
        count = len(labels)
        for vector, label in zip(vectors, labels):
            logit = self._logit(vector)
            loss += (max(logit, 0) - label * logit + math.log1p(math.exp(-abs(logit)))) / count
            error = (self._sigmoid(logit) - label) / count
            bias_gradient += error
            for key, value in vector.items():
                gradient[key] += error * value
        return loss, gradient, bias_gradient

    def fit(self, texts: list[str], labels: list[int]):
        if len(texts) != len(labels) or set(labels) != {0, 1}:
            raise ValueError('Aligned two-class human training data required')
        self.fitted = False
        frequencies = Counter()
        for text in texts:
            frequencies.update(self._counts(text).keys())
        self.idf = {key: math.log((1 + len(texts)) / (1 + frequencies[key])) + 1
                    for key in sorted(frequencies)}
        if not self.idf:
            raise ValueError('Empty human training vocabulary')
        self.weights = dict.fromkeys(self.idf, 0.0)
        self.bias = 0.0
        vectors = [self._vector(text) for text in texts]
        self.initial_loss = self._objective_gradient(vectors, labels)[0]
        for _ in range(self.steps):
            _, gradient, bias_gradient = self._objective_gradient(vectors, labels)
            for key in self.weights:
                self.weights[key] -= self.learning_rate * gradient[key]
            self.bias -= self.learning_rate * bias_gradient
        self.final_loss = self._objective_gradient(vectors, labels)[0]
        if not math.isfinite(self.final_loss) or self.final_loss > self.initial_loss + 1e-12:
            raise ValueError('Review model optimization failed')
        self.fitted = True
        return self

    def predict_proba(self, texts: list[str]) -> list[float]:
        """Return positive probabilities without updating vocabulary or weights."""
        if not self.fitted:
            raise ValueError('Review model not fitted')
        return [self._sigmoid(self._logit(self._vector(text))) for text in texts]


def _model():
    return SparseReviewModel()


def _mixed_order(rows: list[dict], live: str, mixed_seed: int) -> list[dict]:
    """Interleave three uncertain and two SHA256-ranked remaining rows per live."""
    remaining = list(rows)
    ordered = []
    while remaining:
        ordered.extend(remaining[:3])
        remaining = remaining[3:]
        random_rows = sorted(remaining, key=lambda row: (
            hashlib.sha256(
                f'{mixed_seed}:{live}:{row["segment_idx"]}'.encode('utf-8')
            ).digest(), row['segment_idx']))[:2]
        ordered.extend(random_rows)
        selected = {row['segment_idx'] for row in random_rows}
        remaining = [row for row in remaining if row['segment_idx'] not in selected]
    return ordered


def select_queue(data_dir: Path, test_live: str, validation_live: str, limit: int = 25,
                 *, mixed_seed: int | None = None) -> dict:
    """Select missing train-only rows; fail closed before fitting on bad input."""
    if type(limit) is not int or limit < 0:
        raise ValueError('Limit must be nonnegative')
    if mixed_seed is not None and type(mixed_seed) is not int:
        raise ValueError('Mixed seed must be an integer')
    data_dir = Path(data_dir).resolve()
    packets = load_release(data_dir)
    if test_live == validation_live or test_live not in packets or validation_live not in packets:
        raise ValueError('Distinct existing test and validation lives required')
    decisions = _human_decisions(data_dir, packets)
    train_lives = sorted(set(packets) - {test_live, validation_live})
    texts, labels, candidates = [], [], []
    for live in train_lives:
        packet = packets[live]
        excluded = set(packet['quarantined_segment_indices'])
        for row in sorted(packet['rows'], key=lambda item: item['segment_idx']):
            idx = row['segment_idx']
            if idx in excluded:
                continue
            decision = decisions[live].get(idx)
            if decision is None:
                candidates.append((live, idx, row['text']))
            elif decision['decision'] in ('positive', 'negative'):
                texts.append(row['text'])
                labels.append(int(decision['decision'] == 'positive'))
    result = {
        'test_live': test_live, 'validation_live': validation_live, 'train_lives': train_lives,
        'positive_count': sum(labels), 'negative_count': len(labels) - sum(labels),
        'candidate_count': len(candidates), 'queue': [], 'training_eligible': False,
        'score_definition': 'abs(p_positive - 0.5); ascending within each live',
        'selection': 'round robin sorted live IDs; ties by original segment_idx',
        'backend': 'stdlib-sparse-tfidf-l2-logistic-v1',
        'optimizer': {'steps': 600, 'learning_rate': 0.5, 'l2': 0.1,
                      'initialization': 'zero', 'batch': 'full'},
    }
    if mixed_seed is not None:
        result['mixed_seed'] = mixed_seed
        result['selection'] = (
            'round robin sorted live IDs; per live repeat 3 most uncertain '
            '(ties by original segment_idx), then 2 remaining by ascending '
            'SHA256 UTF8 mixed_seed:live:segment_idx; without replacement')
    blockers = []
    if not result['positive_count']:
        blockers.append('No human positives in training lives')
    if not result['negative_count']:
        blockers.append('No human negatives in training lives')
    result['blockers'] = blockers
    if blockers or not candidates or not limit:
        return result
    model = _model()
    try:
        model.fit(texts, labels)
        probabilities = model.predict_proba([item[2] for item in candidates])
    except ValueError:
        result['blockers'] = ['Human training text cannot support the review model']
        return result
    buckets = {live: [] for live in train_lives}
    for (live, idx, _), probability in zip(candidates, probabilities):
        buckets[live].append({'live_id': live, 'segment_idx': idx,
                              'score': abs(float(probability) - 0.5)})
    queues = []
    for live in train_lives:
        rows = sorted(buckets[live], key=lambda row: (row['score'], row['segment_idx']))
        if mixed_seed is not None:
            rows = _mixed_order(rows, live, mixed_seed)
        queues.append(deque(rows))
    while any(queues) and len(result['queue']) < limit:
        for queue in queues:
            if queue and len(result['queue']) < limit:
                result['queue'].append(queue.popleft())
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    parser.add_argument('--test-live', required=True)
    parser.add_argument('--validation-live', required=True)
    parser.add_argument('--limit', type=int, default=25)
    parser.add_argument('--mixed-seed', type=int)
    args = parser.parse_args(argv)
    try:
        result = select_queue(args.data_dir, args.test_live, args.validation_live, args.limit,
                              mixed_seed=args.mixed_seed)
    except (OSError, ValueError, KeyError, TypeError, RecursionError, ImportError):
        # Validator exceptions can contain paths or human evidence. Do not echo them.
        result = {'test_live': args.test_live, 'validation_live': args.validation_live,
                  'queue': [], 'training_eligible': False,
                  'blockers': ['Invalid split, release, or human export; selection rejected']}
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return 1 if result['blockers'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
