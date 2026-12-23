from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from training.src.data import representative_round as r


def fixture_rows():
    rows = []
    for live in r.TRAIN:
        rows.extend(dict(live_id=live, segment_idx=i, label=-1) for i in range(30))
        rows.append(dict(live_id=live, segment_idx=30, label=-2))
    rows.extend(dict(live_id=r.TRAIN[0], segment_idx=100+i, label=1) for i in range(39))
    rows.extend(dict(live_id=r.TRAIN[1], segment_idx=100+i, label=0) for i in range(50))
    rows.extend(dict(live_id=live, segment_idx=0, label=-1)
                for live in ('live_003', 'live_004'))
    return rows


class RepresentativeRoundTests(unittest.TestCase):
    def write_snapshot(self, root, rows):
        path = root / 'Data_parquet/assisted-v1/segments.parquet'
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), path)
        return sha256(path.read_bytes()).hexdigest()

    def test_schema_filter_hash_order_and_no_replacement(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            digest = self.write_snapshot(root, fixture_rows())
            with patch.object(r, 'SNAPSHOT', digest), patch.object(
                    pq, 'read_table', wraps=pq.read_table) as read:
                plan = r.select(root)
                read.assert_called_once_with(
                    root / 'Data_parquet/assisted-v1/segments.parquet',
                    columns=['live_id', 'segment_idx', 'label'],
                    filters=[('live_id', 'in', list(r.TRAIN))])
            self.assertEqual(set(plan), {'test_live', 'validation_live', 'train_lives', 'queue',
                                        'positive_count', 'negative_count', 'training_eligible',
                                        'blockers', 'selection'})
            self.assertEqual(plan['test_live'], 'live_003')
            self.assertEqual(plan['validation_live'], 'live_004')
            self.assertEqual(plan['train_lives'], list(r.TRAIN))
            self.assertEqual((plan['positive_count'], plan['negative_count']), (39, 50))
            self.assertIs(plan['training_eligible'], False)
            self.assertEqual(plan['blockers'], [])
            self.assertEqual(plan['selection'], 'uniform-within-live-v1')
            expected = []
            for live in r.TRAIN:
                indices = sorted(range(30), key=lambda i: sha256(
                    f'364:{live}:{i}'.encode()).hexdigest())[:10]
                expected.extend(dict(live_id=live, segment_idx=i) for i in indices)
            self.assertEqual(plan['queue'], expected)
            self.assertEqual(len({(x['live_id'], x['segment_idx']) for x in plan['queue']}), 50)
            # Reversing physical row order does not change the sample.
            digest = self.write_snapshot(root, list(reversed(fixture_rows())))
            with patch.object(r, 'SNAPSHOT', digest):
                self.assertEqual(r.select(root), plan)

    def test_pin_checked_before_parquet_read(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            self.write_snapshot(root, fixture_rows())
            with patch.object(r, 'SNAPSHOT', 'invalid'), patch.object(pq, 'read_table') as read:
                with self.assertRaisesRegex(ValueError, 'snapshot'):
                    r.select(root)
                read.assert_not_called()

    def test_invalid_cohort_rejected(self):
        rows = fixture_rows()
        variants = [rows + [rows[0]],
                    [x for x in rows if not (x['live_id'] == r.TRAIN[0] and x['label'] == -1
                                             and x['segment_idx'] >= 9)],
                    [x for x in rows if not (x['label'] == 1 and x['segment_idx'] == 100)],
                    rows + [dict(live_id=r.TRAIN[0], segment_idx=999, label=2)]]
        with TemporaryDirectory() as folder:
            root = Path(folder)
            for variant in variants:
                digest = self.write_snapshot(root, variant)
                with patch.object(r, 'SNAPSHOT', digest), self.assertRaises(ValueError):
                    r.select(root)


if __name__ == '__main__':
    unittest.main()
