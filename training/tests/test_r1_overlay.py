"""Synthetic-only tests of the pinned, non-mutating R1 overlay."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from training.src.data import r1_overlay
from training.tests.test_pilot_validation import fixture


class R1OverlayTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.packet, self.document = fixture()
        self.data = {live: [[dict(live_id=live, segment_idx=i, label=-1,
                                  text_raw='Synthetic đoạn', nested={'kept': True})
                            for i in range(11)]] for live in r1_overlay.TRAIN}
        self.path = self.root / 'Data_reports' / r1_overlay.EXPORT_NAME
        self.path.parent.mkdir()
        self.save()
        patches = [patch.object(r1_overlay, 'SNAPSHOT', self.packet['snapshot']),
                   patch.object(r1_overlay, 'SAMPLE_SHA256', self.packet['sample']),
                   patch.object(r1_overlay.train_round, 'packet', return_value=self.packet)]
        for mock in patches:
            mock.start()
            self.addCleanup(mock.stop)

    def save(self):
        raw = json.dumps(self.document).encode()
        self.path.write_bytes(raw)
        r1_hash = patch.object(r1_overlay, 'EXPORT_SHA256', sha256(raw).hexdigest())
        r1_hash.start()
        self.addCleanup(r1_hash.stop)

    def test_copy_labels_manifest_and_no_writes(self):
        original = deepcopy(self.data)
        before = {p.relative_to(self.root): p.read_bytes()
                  for p in self.root.rglob('*') if p.is_file()}
        copied, manifest = r1_overlay.overlay(self.root, self.data, {(r1_overlay.TRAIN[0], 10)})
        self.assertEqual(self.data, original)
        self.assertEqual(before, {p.relative_to(self.root): p.read_bytes()
                                 for p in self.root.rglob('*') if p.is_file()})
        for row in self.document['decisions']:
            actual = copied[row['live_id']][0][row['segment_idx']]['label']
            self.assertEqual(actual, {'positive': 1, 'negative': 0, 'uncertain': -1}[row['decision']])
        self.assertTrue(manifest['development_fit_only'])
        self.assertFalse(manifest['deployment_approved'])
        self.assertEqual(manifest['base_snapshot_sha256'], self.packet['snapshot'])
        self.assertEqual(manifest['sample_sha256'], self.packet['sample'])
        self.assertEqual(manifest['export_sha256'], sha256(self.path.read_bytes()).hexdigest())
        self.assertEqual(manifest['export_name'], self.path.name)
        for live, counts in manifest['per_live'].items():
            decisions = [r['decision'] for r in self.document['decisions'] if r['live_id'] == live]
            for decision in ('positive', 'negative', 'uncertain'):
                self.assertEqual(counts[decision], decisions.count(decision))
            self.assertEqual(counts['applied'], 10 - decisions.count('uncertain'))
            self.assertEqual(copied[live][0][10]['label'], -1)
        copied[r1_overlay.TRAIN[0]][0][0]['nested']['kept'] = False
        self.assertEqual(self.data, original)

    def test_rejects_overlap_including_uncertain(self):
        for row in self.document['decisions']:
            with self.subTest(decision=row['decision']), self.assertRaisesRegex(ValueError, 'overlaps'):
                r1_overlay.overlay(self.root, self.data, {(row['live_id'], row['segment_idx'])})

    def test_rejects_wrong_original_label_and_inventory(self):
        for change in ('positive', 'negative', 'bool', 'float', 'missing', 'duplicate', 'text', 'live', 'groups'):
            data = deepcopy(self.data)
            rows = data[r1_overlay.TRAIN[0]][0]
            if change in ('positive', 'negative', 'bool', 'float'):
                rows[0]['label'] = {'positive': 1, 'negative': 0, 'bool': False, 'float': -1.0}[change]
            elif change == 'missing':
                rows.pop(0)
            elif change == 'duplicate':
                rows.append(deepcopy(rows[0]))
            elif change == 'text':
                rows[0]['text_raw'] = 'Changed'
            elif change == 'live':
                rows[0]['live_id'] = 'other'
            else:
                del data[r1_overlay.TRAIN[0]]
            original = deepcopy(data)
            with self.subTest(change=change), self.assertRaises(ValueError):
                r1_overlay.overlay(self.root, data, set())
            self.assertEqual(data, original)

    def test_export_hash_is_pinned(self):
        self.path.write_bytes(self.path.read_bytes() + b' ')
        with self.assertRaisesRegex(ValueError, 'export hash'):
            r1_overlay.overlay(self.root, self.data, set())

    def test_sample_and_snapshot_are_pinned(self):
        for field in ('sample', 'snapshot'):
            with patch.dict(self.packet, {field: 'wrong'}):
                with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'snapshot or sample'):
                    r1_overlay.overlay(self.root, self.data, set())

    def test_uses_complete_blind_validator(self):
        for change in ('partial', 'assisted', 'eligible', 'duplicate'):
            with self.subTest(change=change):
                _, self.document = fixture()
                if change == 'partial':
                    self.document['decisions'].pop()
                elif change == 'assisted':
                    self.document['review_mode'] = 'assisted'
                elif change == 'eligible':
                    self.document['training_eligible'] = True
                else:
                    self.document['decisions'][0] = deepcopy(self.document['decisions'][1])
                self.save()
                with self.assertRaises(ValueError):
                    r1_overlay.overlay(self.root, self.data, set())


if __name__ == '__main__':
    unittest.main()
