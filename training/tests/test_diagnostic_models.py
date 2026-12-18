"""Synthetic tests only: rule boundaries and train-only sparse diagnostics."""
import copy
import math
import unittest

from training.src.data.active_review import SparseReviewModel
from training.src.data.diagnostic_models import DiagnosticModel, predict


class DiagnosticModelTests(unittest.TestCase):
    def test_rule_phrases_and_unicode_word_boundaries(self):
        phrases = ['có tác dụng', 'có khả năng', 'giúp', 'chống', 'mình thử',
                   'mọi người nhìn', 'trước và sau']
        positives = [f'({phrase.upper()})!' for phrase in phrases]
        positives += ['có\t tác\n dụng', 'xin giúp tôi']
        negatives = ['', 'giảm giá chốt đơn', 'giup', 'chốngchỉ', 'xgiúp',
                     'giúp2', '_giúp', 'có tác dụngphụ', 'có, tác dụng']
        result = predict(['good', 'bad'], [1, 0], positives + negatives)
        self.assertEqual(result['M0'], [1.0] * len(positives) + [0.0] * len(negatives))

    def test_train_only_idf_and_transform_does_not_mutate(self):
        texts = ['alpha alpha', 'beta']
        model = DiagnosticModel().fit(texts, [1, 0])
        self.assertAlmostEqual(model.idf[('word', 'alpha')], math.log(3 / 2) + 1)
        self.assertNotIn(('word', 'heldoutsecret'), model.idf)
        before = copy.deepcopy(model.__dict__)
        expected = model.predict_proba(['alpha', 'heldoutsecret'])
        model.predict_proba(['heldoutsecret ' * 100, 'newword'])
        self.assertEqual(model.__dict__, before)
        self.assertEqual(model.predict_proba(['alpha', 'heldoutsecret']), expected)
        small = predict(texts, [1, 0], ['alpha'])
        large = predict(texts, [1, 0], ['alpha', 'heldoutsecret ' * 100])
        for key in small:
            self.assertEqual(small[key][0], large[key][0])

    def test_features_reuse_review_tfidf(self):
        texts = ['Alpha alpha', 'beta alpha']
        model = DiagnosticModel().fit(texts, [1, 0])
        reference = SparseReviewModel()
        reference.idf = model.idf.copy()
        self.assertEqual(model._vector('ALPHA beta unseen'),
                         reference._vector('ALPHA beta unseen'))
        indexed = dict(model._indexed_vector('ALPHA beta unseen'))
        self.assertEqual(indexed, {model.feature_indices[key]: value
                                  for key, value in reference._vector('ALPHA beta unseen').items()})

    def test_inverse_frequency_weights_and_intercept(self):
        texts, labels = ['same'] * 4, [0, 0, 0, 1]
        plain = DiagnosticModel().fit(texts, labels)
        balanced = DiagnosticModel('balanced').fit(texts, labels)
        self.assertEqual(plain.class_weights, {0: 1.0, 1: 1.0})
        self.assertEqual(balanced.class_weights, {0: 2 / 3, 1: 2.0})
        self.assertAlmostEqual(sum(balanced.class_weights[y] for y in labels), 4)
        self.assertAlmostEqual(balanced.predict_proba(['same'])[0], 0.5)
        self.assertLess(plain.predict_proba(['same'])[0], 0.3)
        self.assertEqual((plain.l2, plain.learning_rate, plain.steps), (0.01, 1.0, 150))

    def test_toy_direction_api_determinism_and_empty_eval(self):
        texts = ['wonderful useful excellent'] * 3 + ['boring ordinary irrelevant'] * 3
        labels = [1] * 3 + [0] * 3
        result = predict(texts, labels, [texts[0], texts[-1], ''])
        self.assertEqual(set(result), {'M0', 'M1', 'M1_balanced'})
        self.assertEqual(result, predict(texts, labels, [texts[0], texts[-1], '']))
        for key, scores in result.items():
            self.assertEqual(len(scores), 3)
            self.assertTrue(all(type(p) is float and math.isfinite(p) and 0 <= p <= 1
                                for p in scores))
            if key != 'M0':
                self.assertGreater(scores[0], 0.8)
                self.assertLess(scores[1], 0.2)
        self.assertEqual(predict(texts, labels, []),
                         {'M0': [], 'M1': [], 'M1_balanced': []})

    def test_invalid_training_rejected(self):
        for texts, labels in [([], []), (['a'], [1]), (['a', 'b'], [0]),
                              (['', ''], [0, 1]), (['a', 'b'], [0, 2])]:
            with self.subTest(texts=texts, labels=labels), self.assertRaises(ValueError):
                predict(texts, labels, [])
        with self.assertRaises(ValueError):
            DiagnosticModel('unknown')
        with self.assertRaises(ValueError):
            DiagnosticModel().predict_proba(['text'])


if __name__ == '__main__':
    unittest.main()
