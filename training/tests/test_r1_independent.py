"""Real-data integration check for the independent R1 overlay; opt in explicitly."""
import copy
import json
import os
from pathlib import Path
import unittest


@unittest.skipUnless(os.environ.get('RUN_R1_REAL') == '1', 'Set RUN_R1_REAL=1 to read real training data')
class R1IndependentIntegrationTests(unittest.TestCase):
    def test_pinned_version(self):
        from training.src.data.r1_cohort import cohort
        mixed, manifest = cohort(Path('data').resolve())
        labels = [r['label'] for runs in mixed.values() for run in runs for r in run]
        self.assertEqual((labels.count(1), labels.count(0)), (45, 94))
        self.assertEqual(manifest['input_sha256'],
                         '9c25924deb4d559920191867efb888abf14945742724ff6b67e615c0be062125')

    def test_overlay_matches_blind_review_without_mutating_inputs(self):
        from training.src.data import group_generalization
        from training.src.data import silver_blind
        from training.src.data.r1_overlay import overlay

        root = Path('data').resolve()
        data = group_generalization.load(root)
        original_data = copy.deepcopy(data)
        pilot_keys = {
            (row['live_id'], row['segment_idx'])
            for row in silver_blind.packet(root)['rows']
        }
        original_pilot_keys = set(pilot_keys)
        expected_path = root / 'Data_reports' / 'train-blind-r1-1797536801985.json'
        expected_document = json.loads(expected_path.read_text(encoding='utf-8'))
        expected = {
            (item['live_id'], item['segment_idx']): {'positive': 1, 'negative': 0}[item['decision']]
            for item in expected_document['decisions']
        }

        copied_data, manifest = overlay(root, data, pilot_keys)

        self.assertEqual(len(expected), 50)
        unlabeled = {(live, row['segment_idx']) for live, runs in data.items()
                     for run in runs for row in run if row['label'] == -1}
        self.assertTrue(set(expected) <= unlabeled)
        self.assertEqual(data, original_data, 'overlay mutated its input data')
        self.assertEqual(pilot_keys, original_pilot_keys, 'overlay mutated pilot keys')
        self.assertEqual(set(copied_data), set(data))

        changes = {}
        for live, runs in data.items():
            result_runs = copied_data[live]
            self.assertEqual(len(result_runs), len(runs))
            for run, result_run in zip(runs, result_runs, strict=True):
                self.assertEqual(len(result_run), len(run))
                for row, result_row in zip(run, result_run, strict=True):
                    key = (row['live_id'], row['segment_idx'])
                    if key in expected:
                        self.assertNotIn(key, pilot_keys, f'pilot key overlaid: {key}')
                        self.assertEqual(set(result_row), set(row))
                        for field, value in row.items():
                            if field != 'label':
                                self.assertEqual(result_row[field], value, f'{key}: {field} changed')
                        self.assertNotEqual(result_row['label'], row['label'], f'{key} was not changed')
                        self.assertEqual(result_row['label'], expected[key], f'{key} decision mismatch')
                        changes[key] = result_row['label']
                    else:
                        self.assertEqual(result_row, row, f'unexpected change at {key}')
        self.assertEqual(changes, expected)
        self.assertEqual(sum(changes.values()), 6)
        self.assertTrue(original_pilot_keys.isdisjoint(changes))
        self.assertIs(manifest['development_fit_only'], True)
        self.assertIs(manifest['deployment_approved'], False)


if __name__ == '__main__':
    unittest.main()
