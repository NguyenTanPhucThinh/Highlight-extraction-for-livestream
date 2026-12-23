"""Synthetic strict assisted provenance gates and read-only real CLI smoke test."""
import copy
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
import unittest

from training.src.data import assisted_validation as assisted
from training.tests import test_blind_validation as blind_tests


class AssistedValidationTests(unittest.TestCase):
    # Reuse the synthetic validated release fixture, not any real transcript.
    export = blind_tests.BlindValidationTests.export
    snapshot = blind_tests.BlindValidationTests.snapshot

    def setUp(self):
        blind_tests.BlindValidationTests.setUp(self)
        hints = json.loads(self.source.read_text(encoding='utf-8'))['suggestions']
        for decision, hint in zip(self.document['decisions'], hints):
            provenance = json.loads(decision['notes'].split('\n')[0])
            provenance.update(review_mode='ai_assisted', ai_decision=hint['decision'],
                              ai_reason=hint['reason'], votes=hint['votes'])
            decision['notes'] = json.dumps(provenance) + '\noptional private note'

    def test_sorted_human_labels_only_deduplicated_and_read_only(self):
        self.document['decisions'].reverse()
        self.export()
        self.export(name='backup/copy.json')
        before = self.snapshot()
        rows = assisted.load_validation(self.root)
        self.assertEqual(rows, [(0, 'Synthetic quote 0', 1),
                                (2, 'Synthetic quote 2', 0), (3, 'Synthetic quote 3', 0)])
        self.assertEqual(before, self.snapshot())
        # AI hints are all negative; the first human override must still be 1.
        self.assertEqual(rows[0][2], 1)

    def test_empty_missing_uncertain_and_single_class_rejected(self):
        with self.assertRaises(ValueError):
            assisted.load_validation(self.root)
        for mode in ('missing', 'uncertain', 'single_class'):
            with self.subTest(mode=mode):
                document = copy.deepcopy(self.document)
                if mode == 'missing':
                    document['decisions'].pop()
                else:
                    document['decisions'][0]['decision'] = (
                        'uncertain' if mode == 'uncertain' else 'negative')
                self.export(document)
                with self.assertRaises(ValueError):
                    assisted.load_validation(self.root)

    def test_every_provenance_field_bound_and_no_extra_fields(self):
        first = json.loads(self.document['decisions'][0]['notes'].split('\n')[0])
        for key in first:
            for mode in ('missing', 'mismatch'):
                with self.subTest(key=key, mode=mode):
                    document = copy.deepcopy(self.document)
                    provenance = copy.deepcopy(first)
                    if mode == 'missing':
                        del provenance[key]
                    else:
                        provenance[key] = 'WRONG_PRIVATE_VALUE'
                    document['decisions'][0]['notes'] = json.dumps(provenance)
                    self.export(document)
                    with self.assertRaises(ValueError):
                        assisted.load_validation(self.root)
        for change in ({'extra': True}, {'action': 'explicit_accept_ai'},
                       {'review_mode': 'blind'}, {'votes': dict(Brain='positive',
                         Worker='negative', Tester='negative')}):
            document = copy.deepcopy(self.document)
            document['decisions'][0]['notes'] = json.dumps(dict(first, **change))
            self.export(document)
            with self.assertRaises(ValueError):
                assisted.load_validation(self.root)

    def test_exact_first_line_and_evidence_and_hard_negative(self):
        first = self.document['decisions'][0]['notes'].split('\n')[0]
        for mode in ('duplicate', 'nan', 'multiline', 'text', 'evidence', 'hard_negative'):
            with self.subTest(mode=mode):
                document = copy.deepcopy(self.document)
                decision = document['decisions'][1]
                if mode == 'duplicate':
                    decision['notes'] = first[:-1] + ', "model":"duplicate"}'
                elif mode == 'nan':
                    decision['notes'] = '{"votes":NaN}'
                elif mode == 'multiline':
                    decision['notes'] = json.dumps(json.loads(first), indent=2)
                elif mode == 'text':
                    decision['notes'] = 'Human reviewed this without provenance'
                elif mode == 'evidence':
                    decision['evidence'] = 'Different quote'
                else:
                    decision['hard_negative'] = True
                self.export(document)
                with self.assertRaises(ValueError):
                    assisted.load_validation(self.root)

    def test_raw_suggestion_hash_not_canonical_json(self):
        self.export()
        self.source.write_bytes(self.source.read_bytes() + b'\n')
        with self.assertRaises(ValueError):
            assisted.load_validation(self.root)

    def test_conflicting_backups_and_identity_version_mixing_rejected(self):
        self.export()
        for key in ('reviewer', 'annotation_version', 'decision', 'notes'):
            with self.subTest(key=key):
                document = copy.deepcopy(self.document)
                if key in ('reviewer', 'annotation_version'):
                    document[key] = 'PRIVATE_OTHER'
                elif key == 'decision':
                    document['decisions'][0][key] = 'negative'
                else:
                    document['decisions'][0][key] += ' changed'
                self.export(document, name='backup/conflict.json')
                with self.assertRaises(ValueError):
                    assisted.load_validation(self.root)

    def test_invalid_consensus_and_release_rejected(self):
        self.export()
        raw = self.source.read_bytes()
        for mode in ('missing', 'invalid', 'votes', 'manifest'):
            with self.subTest(mode=mode):
                if mode == 'missing':
                    self.source.unlink()
                elif mode == 'invalid':
                    self.source.write_text('{"private": NaN}', encoding='utf-8')
                else:
                    document = json.loads(raw)
                    if mode == 'votes':
                        document['suggestions'][0]['votes']['Brain'] = 'unknown'
                    else:
                        document['manifest_sha256'] = 'stale'
                    self.source.write_text(json.dumps(document), encoding='utf-8')
                with self.assertRaises((ValueError, OSError)):
                    assisted.load_validation(self.root)
                self.source.write_bytes(raw)
        transcript = self.root / 'Data_text_release/v1/transcripts/live_004.jsonl'
        transcript.write_bytes(transcript.read_bytes() + b'\n')
        with self.assertRaises(ValueError):
            assisted.load_validation(self.root)

    def test_cli_aggregate_only_and_safe_failure(self):
        self.export()
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(assisted.main(['--data-dir', str(self.root)]), 0)
        result = json.loads(output.getvalue())
        self.assertEqual(result, dict(positive=1, negative=2, validation_ready=True,
                         assisted_validation=True, independent_validation=False,
                         training_eligible=False, event_scoring_eligible=False))
        self.source.unlink()
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(assisted.main(['--data-dir', str(self.root)]), 1)
        self.assertFalse(json.loads(output.getvalue())['validation_ready'])
        for private in ('PRIVATE', 'Synthetic quote', 'live_003', str(self.root)):
            self.assertNotIn(private, output.getvalue())

    def test_real_cli_read_only_aggregate_flags(self):
        repo = Path(__file__).resolve().parents[2]
        data = repo / 'data'
        if not data.is_dir():
            self.skipTest('Real data not installed')
        roots = [data / name for name in ('Data_label_review', 'Data_text_release',
                                         'Data_consensus_suggestions')]
        before = {str(root): self.snapshot(root) for root in roots}
        completed = subprocess.run([sys.executable, '-m', 'training.src.data.assisted_validation',
                                    '--data-dir', str(data)], cwd=repo, capture_output=True,
                                   text=True, check=False)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
        result = json.loads(completed.stdout)
        self.assertEqual(set(result), {'positive', 'negative', 'validation_ready',
                         'assisted_validation', 'independent_validation',
                         'training_eligible', 'event_scoring_eligible'})
        self.assertGreater(result['positive'], 0)
        self.assertGreater(result['negative'], 0)
        self.assertTrue(result['assisted_validation'])
        self.assertFalse(result['independent_validation'])
        self.assertFalse(result['training_eligible'])
        self.assertEqual(before, {str(root): self.snapshot(root) for root in roots})


if __name__ == '__main__':
    unittest.main()
