import unittest
from training.src.data.parquet_snapshot import check_rows, splits


class SnapshotTests(unittest.TestCase):
    def test_inactive_rotations(self):
        plan = splits()
        ids = set(plan['train']) | {plan['validation'], plan['test']}
        self.assertEqual(len(ids), 7)
        self.assertEqual({f['test'] for f in plan['folds']}, ids)
        for fold in plan['folds']:
            self.assertFalse(fold['enabled'])
            self.assertEqual(len(fold['train']), 5)
            self.assertEqual(set(fold['train']) | {fold['test'], fold['validation']}, ids)

    def test_no_implicit_labels_or_duplicates(self):
        raw = dict(live_id='live_001', segment_idx=4, legacy_positive=True)
        inputs = dict(segments=[raw], reviews=[])
        row = dict(raw, highlight_id='old', label=-1)
        check_rows(inputs, [row])
        for changed in ([], [row, row], [dict(row, label=1)], [dict(row, highlight_id=None)]):
            with self.assertRaises(ValueError):
                check_rows(inputs, changed)
        inputs['reviews'] = [dict(live_id='live_001', segment_idx=4, label=0)]
        check_rows(inputs, [dict(row, label=0)])
        with self.assertRaises(ValueError):
            check_rows(inputs, [row])
