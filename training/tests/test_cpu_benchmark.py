import unittest
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from training.tests.check_cpu_benchmark import merge, CANDIDATES
from training.src.data.cpu_benchmark import parity


class MergeTests(unittest.TestCase):
    def test_merge_requires_all_candidates_and_matching_metadata(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root / 'Data_reports'
            folder.mkdir()
            out = folder / 'cpu-benchmark-v1.json'
            with self.assertRaises(FileNotFoundError):
                merge(root)
            for name in CANDIDATES:
                part = folder / f'cpu-{name}-v1.json'
                part.write_text(json.dumps(dict(threads=2, models={name: {}})), encoding='utf-8-sig')
            valid = part.read_bytes()
            for data in (dict(threads=3, models={name: {}}), dict(threads=2, models={'M2': {}})):
                part.write_text(json.dumps(data))
                with self.assertRaises(ValueError):
                    merge(root)
                self.assertFalse(out.exists())
            part.write_bytes(valid)
            with patch('training.tests.check_cpu_benchmark.check') as check:
                result = merge(root)
                check.assert_called_once_with(root, result)
                self.assertEqual(set(result['models']), set(CANDIDATES))
                self.assertEqual(json.loads(out.read_bytes()), result)
                with self.assertRaises(FileExistsError):
                    merge(root)


class ParityTests(unittest.TestCase):
    def test_all_validation_probabilities(self):
        result = parity([.8]*211, [.800001]*211, .65)
        self.assertEqual(result['count'], 211)
        self.assertEqual(result['flips'], 0)
        self.assertAlmostEqual(result['max_absolute_error'], .000001)

    def test_reject_wrong_shape_drift_nonfinite_and_threshold_flip(self):
        for actual in ([.65]*210, [.65]*210+[.651], [.65]*210+[float('nan')],
                       [.65]*210+[.6499999], [.65]*210+[1.1]):
            with self.assertRaises(ValueError):
                parity([.65]*211, actual, .65)
