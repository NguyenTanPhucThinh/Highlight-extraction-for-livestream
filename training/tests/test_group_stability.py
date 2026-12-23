import json
import unittest
from unittest.mock import patch

from training.src.data import group_stability as g
from training.src.data.assisted_comparison import sweep
from training.src.data.review_diagnostic import metrics


class GroupStabilityTests(unittest.TestCase):
    def test_exact_schema_and_shared_metrics(self):
        pairs = [(0, .1), (1, .45), (0, .3), (1, .9)]
        result = g.summarize(pairs, .5)
        self.assertEqual(set(result), {'fixed', 'oracle_only', 'distribution', 'brier',
                                      'predicted_positive_rate', 'true_positive_prevalence',
                                      'sensitivity'})
        self.assertEqual(result['fixed'], dict(threshold=.5, **metrics(pairs, .5)))
        self.assertEqual(result['oracle_only'], dict(
            selectable=False, **sweep([y for y, _ in pairs], [s for _, s in pairs])['tuned']))
        self.assertEqual(set(result['distribution']), {'all', 'positives', 'negatives'})
        for distribution in result['distribution'].values():
            self.assertEqual(set(distribution), {'min', 'p10', 'median', 'p90', 'max', 'mean'})
        self.assertAlmostEqual(result['brier'], (.01 + .55 ** 2 + .09 + .01) / 4)
        self.assertEqual(result['predicted_positive_rate'], .25)
        self.assertEqual(result['true_positive_prevalence'], .5)
        self.assertEqual(set(result['sensitivity']), {'lower', 'upper'})
        for name, threshold in [('lower', .45), ('upper', .55)]:
            self.assertEqual(result['sensitivity'][name],
                             dict(threshold=threshold, f1=metrics(pairs, threshold)['f1']))
        self.assertEqual(json.loads(json.dumps(result, allow_nan=False)), result)

    def test_interpolated_distributions_and_singletons(self):
        result = g.summarize([(0, 0.), (1, 1.)], .5)
        self.assertEqual(result['distribution']['all'],
                         dict(min=0., p10=.1, median=.5, p90=.9, max=1., mean=.5))
        for name, value in [('positives', 1.), ('negatives', 0.)]:
            self.assertEqual(set(result['distribution'][name].values()), {value})
        self.assertEqual(result['brier'], 0.)

    def test_inclusive_threshold_ties_and_legitimate_repeated_pairs(self):
        pairs = [(0, .5), (1, .5), (1, .5)]
        result = g.summarize(pairs, .5)
        self.assertEqual(result['fixed']['tp'], 2)
        self.assertEqual(result['fixed']['fp'], 1)
        self.assertEqual(result['predicted_positive_rate'], 1.)
        self.assertEqual(result['true_positive_prevalence'], 2 / 3)
        self.assertEqual(pairs, [(0, .5), (1, .5), (1, .5)])

    def test_sensitivity_clamped_at_probability_bounds(self):
        for threshold, lower, upper in [(0., 0., .05), (1., .95, 1.)]:
            result = g.summarize([(0, 0.), (1, 1.)], threshold)
            self.assertEqual(result['sensitivity']['lower']['threshold'], lower)
            self.assertEqual(result['sensitivity']['upper']['threshold'], upper)

    def test_invalid_inputs_fail_before_oracle(self):
        invalid_pairs = [[], [(0, .2)], [(1, .8)], [(2, .5), (0, .1)],
                         [(True, .8), (0, .2)], [(1., .8), (0, .2)]]
        for score in [float('nan'), float('inf'), -float('inf'), -.01, 1.01, '0.5', None, True]:
            invalid_pairs.append([(0, .1), (1, score)])
        with patch.object(g, 'sweep') as oracle:
            for pairs in invalid_pairs:
                with self.subTest(pairs=pairs), self.assertRaises(ValueError):
                    g.summarize(pairs, .5)
            for threshold in [float('nan'), float('inf'), -.1, 1.1, None, '.5', True]:
                with self.subTest(threshold=threshold), self.assertRaises(ValueError):
                    g.summarize([(0, .1), (1, .9)], threshold)
            oracle.assert_not_called()


if __name__ == '__main__':
    unittest.main()
