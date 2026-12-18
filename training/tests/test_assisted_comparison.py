import unittest
from unittest.mock import Mock, patch
from training.src.data import assisted_comparison as a


class ComparisonTests(unittest.TestCase):
    def test_relative_root_normalized_before_export_checks(self):
        from pathlib import Path
        packets = {live: {'rows': []} for live in a.TRAIN}
        with patch.object(a, 'load_release', return_value=packets), patch.object(a, '_human_decisions') as read:
            a.train_rows(Path('data'))
            read.assert_called_once_with(Path('data').resolve(), packets)

    def test_grid_ties_and_ap(self):
        r = a.sweep([1, 0], [.45, .3])
        self.assertEqual(len(r['grid']), 19)
        self.assertEqual(r['default']['f1'], 0)
        self.assertEqual(r['tuned']['threshold'], .45)
        self.assertEqual(r['tuned']['f1'], 1.)
        self.assertEqual({m['ap'] for m in r['grid']}, {1.})
        self.assertEqual(a.sweep([0, 1], [0., 1.])['tuned']['threshold'], .5)
        with self.assertRaises(ValueError):
            a.sweep([0, 1], [.4])

    def test_split_guards_and_training_arguments(self):
        groups = {live: [(0, live, int(i == 0))] for i, live in enumerate(a.TRAIN)}
        encoder = Mock()
        validation = [(0, 'first', 0), (1, 'second', 1)]
        for invalid in ([(0, ' LIVE_001 ', 0), validation[1]], [validation[0]] * 2):
            with self.assertRaises(ValueError):
                a.compare(groups, invalid, encoder)
        with self.assertRaises(ValueError):
            a.compare(dict(groups, live_003=[]), validation, encoder)
        encoder.encode.assert_not_called()
        with patch.object(a, 'predict', return_value={'M0': [0., 1.]}) as predict, \
             patch.object(a, 'logistic', return_value=[.2, .8]) as lr:
            result = a.compare(groups, validation, encoder)
            predict.assert_called_once_with(list(a.TRAIN), [1, 0, 0, 0, 0], ['first', 'second'])
            for call in lr.call_args_list:
                self.assertEqual(call.args[1], [1, 0, 0, 0, 0])
            self.assertFalse(result['independent_evaluation'])
            self.assertFalse(result['training_eligible'])
