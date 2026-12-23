import unittest
from training.src.data.final_test import resolve, score


class LockedTests(unittest.TestCase):
    def setUp(self):
        self.rows = [dict(live_id='live_003', segment_idx=i, context_run_id=str(i), text='test') for i in (4, 9)]
        self.votes = {4: ['negative'], 9: ['negative','positive']}
        self.decision = dict(ui_position=2, segment_idx=9, decision='positive')

    def test_unresolved_wrong_position_and_duplicate_rejected(self):
        for choices in ([], [dict(self.decision, ui_position=1)], [self.decision]*2):
            with self.assertRaises(ValueError):
                resolve(self.rows, self.votes, choices)

    def test_separate_runs_and_locked_threshold(self):
        labels = resolve(self.rows, self.votes, [self.decision])
        self.assertEqual(labels, {4: 0, 9: 1})
        it = iter([.44, .45])
        def predict(batch):
            self.assertEqual(batch, ['test'])
            return [next(it)]
        self.assertEqual(score(self.rows, labels, predict)['segment_metrics']['f1'], 1.)
        with self.assertRaises(ValueError):
            score(self.rows, labels, lambda batch: [])
