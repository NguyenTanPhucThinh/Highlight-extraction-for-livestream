"""M3 loader parity and fail-closed tamper checks against the accepted snapshot."""
from hashlib import sha256
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from training.src.data import m3_inputs

ROOT = Path(__file__).resolve().parents[2] / 'data'


@unittest.skipUnless((ROOT / 'Data_parquet' / 'assisted-v1').exists(), 'Private assisted-v1 snapshot not installed')
class M3InputsTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.folder = self.root / 'Data_parquet' / 'assisted-v1'
        shutil.copytree(ROOT / 'Data_parquet' / 'assisted-v1', self.folder)
        (self.root / 'Data_reports').mkdir()
        shutil.copyfile(ROOT / 'Data_reports' / 'assisted-comparison-v1.json',
                        self.root / 'Data_reports' / 'assisted-comparison-v1.json')

    def change_json(self, path, change):
        value = json.loads(path.read_text(encoding='utf8'))
        change(value)
        path.write_text(json.dumps(value), encoding='utf8')

    def rehash(self, name):
        self.change_json(self.folder / 'dataset_manifest.json',
                         lambda m: m['sha256'].update({
                             name: sha256((self.folder / name).read_bytes()).hexdigest()}))

    def change_rows(self, change):
        path = self.folder / 'segments.parquet'
        table = pq.read_table(path)
        rows = table.to_pylist()
        change(rows)
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
        self.rehash('segments.parquet')

    def test_real_parity_order_and_projection(self):
        reader = pq.read_table
        with patch.object(pq, 'read_table', wraps=reader) as read:
            train, labels, val, truth = m3_inputs.load(self.root)
        self.assertEqual((len(train), sum(labels), len(val), sum(truth)), (89, 39, 211, 50))
        self.assertTrue(all(type(x) is list for x in (train, labels, val, truth)))
        self.assertEqual(read.call_args.kwargs['columns'],
                         ['live_id', 'segment_idx', 'text_raw', 'label'])
        self.assertEqual(read.call_args.kwargs['filters'],
                         [('live_id', 'in', [*m3_inputs.TRAIN, 'live_004']),
                          ('label', 'in', [0, 1])])
        rows = sorted(reader(self.folder / 'segments.parquet').to_pylist(),
                      key=lambda r: (r['live_id'], r['segment_idx']))
        expected = [r for r in rows if r['live_id'] in m3_inputs.TRAIN and r['label'] in (0, 1)]
        self.assertEqual(train, [r['text_raw'] for r in expected])
        self.assertEqual(labels, [r['label'] for r in expected])
        self.assertEqual(m3_inputs.load(ROOT), (train, labels, val, truth))

    def test_file_tamper(self):
        for name in sorted(m3_inputs.FILES):
            path = self.folder / name
            original = path.read_bytes()
            path.write_bytes(original + b' ')
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, 'SHA256'):
                m3_inputs.load(self.root)
            path.write_bytes(original)

    def test_rehashed_split_tamper(self):
        path = self.folder / 'splits.json'
        self.change_json(path, lambda p: p.update(test='live_004', validation='live_003'))
        self.rehash('splits.json')
        with self.assertRaisesRegex(ValueError, 'split plan'):
            m3_inputs.load(self.root)

    def test_enabled_fold_rejected(self):
        self.change_json(self.folder / 'splits.json',
                         lambda p: p['folds'][0].update(enabled=True))
        self.rehash('splits.json')
        with self.assertRaisesRegex(ValueError, 'split plan'):
            m3_inputs.load(self.root)

    def test_report_cannot_repin(self):
        self.change_json(self.root / 'Data_reports' / 'assisted-comparison-v1.json',
                         lambda r: r.update(input_sha256='0' * 64))
        with self.assertRaisesRegex(ValueError, 'pinned'):
            m3_inputs.load(self.root)

    def test_rehashed_raw_text_tamper(self):
        self.change_rows(lambda rows: next(r for r in rows if r['live_id'] == 'live_004'
                                         and r['label'] in (0, 1)).update(text_raw='tampered'))
        with self.assertRaisesRegex(ValueError, 'fingerprint'):
            m3_inputs.load(self.root)

    def test_rehashed_label_tamper(self):
        self.change_rows(lambda rows: next(r for r in rows if r['live_id'] == 'live_004'
                                         and r['label'] == 1).update(label=-2))
        with self.assertRaisesRegex(ValueError, 'counts'):
            m3_inputs.load(self.root)

    def test_duplicate_rejected(self):
        self.change_rows(lambda rows: rows.append(next(r for r in rows
                         if r['live_id'] == 'live_004' and r['label'] in (0, 1)).copy()))
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            m3_inputs.load(self.root)

    def test_metadata_never_features_and_physical_order_irrelevant(self):
        expected = m3_inputs.load(self.root)

        def change(rows):
            rows.reverse()
            for row in rows:
                row['text_normalized'] = 'not a feature'
                row['product_name'] = 'not a feature'
        self.change_rows(change)
        self.assertEqual(m3_inputs.load(self.root), expected)

    def test_manifest_scope_rejected(self):
        self.change_json(self.folder / 'dataset_manifest.json',
                         lambda m: m.update(training_eligible=True))
        with self.assertRaisesRegex(ValueError, 'manifest'):
            m3_inputs.load(self.root)


if __name__ == '__main__':
    unittest.main()
