"""Synthetic blind provenance boundaries and read-only real CLI smoke test."""
import copy
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from training.src.data import blind_validation as blind
from training.src.data import review
from training.src.data.quick_review import MODEL


class BlindValidationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        release = self.root / 'Data_text_release/v1'
        artifacts = {}
        for live in ('live_004', 'live_003'):
            annotation = {'source_hashes': {'source.json': 'abc'}, 'products': [],
                          'segments': [{'type': 'product', 'start_idx': 0, 'end_idx': 0}],
                          'quarantined_segment_indices': [1]}
            rows = [{'segment_idx': idx, 'live_id': live, 'text': f'Synthetic quote {idx}',
                     'start': idx * 2, 'end': idx * 2 + 1, 'context_run_id': 'run'}
                    for idx in (0, 2, 3)]
            seeds = [{'segment_idx': idx, 'label': 1 if idx == 0 else -1} for idx in range(4)]
            artifacts.update({f'annotations/{live}.json': json.dumps(annotation),
                              f'transcripts/{live}.jsonl': '\n'.join(map(json.dumps, rows)),
                              f'reviews/{live}.jsonl': '\n'.join(map(json.dumps, seeds))})
        for name, text in artifacts.items():
            path = release / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(text.encode())
        manifest = dict(release_version='v1', text_only_review_ready=True,
                        source_parity_verified=True, training_eligible=False,
                        lives=[{'live_id': live} for live in ('live_004', 'live_003')],
                        artifacts=[{'path': name, 'sha256': review.digest(text.encode())}
                                   for name, text in artifacts.items()])
        (release / 'dataset_manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
        self.packets = review.load_release(self.root)
        self.packet = self.packets['live_004']
        self.source = self.root / 'Data_consensus_suggestions/v1/live_004.json'
        self.source.parent.mkdir(parents=True)
        suggestions = [dict(segment_idx=row['segment_idx'], decision='negative', reason='synthetic',
                            annotation_source='ai_suggested',
                            votes=dict(Brain='negative', Worker='negative', Tester='negative'),
                            priority=row['legacy_positive']) for row in self.packet['rows']]
        self.source.write_text(json.dumps(dict(live_id='live_004', model=MODEL,
                               manifest_sha256=self.packet['manifest_sha256'],
                               training_eligible=False, suggestions=suggestions)), encoding='utf-8')
        self.document = {key: self.packet[key] for key in (
            'review_version', 'release_version', 'live_id', 'manifest_sha256',
            'source_hashes', 'input_hashes')}
        self.document.update(reviewer='PRIVATE_REVIEWER', annotation_version='PRIVATE_VERSION', decisions=[])
        for row, label in zip(self.packet['rows'], ('positive', 'negative', 'negative')):
            provenance = dict(annotation_source='human_reviewed', action='human_override', model=MODEL,
                              suggestion_sha256=review.digest(self.source.read_bytes()),
                              manifest_sha256=self.packet['manifest_sha256'], review_mode='blind',
                              reviewer=self.document['reviewer'],
                              annotation_version=self.document['annotation_version'], evidence_quote=row['text'])
            self.document['decisions'].append(dict(segment_idx=row['segment_idx'], decision=label,
                evidence=row['text'], hard_negative=False, notes=json.dumps(provenance) + '\noptional note'))

    def export(self, document=None, name='review.json'):
        path = self.root / 'Data_label_review' / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document or self.document), encoding='utf-8')
        return path

    def snapshot(self, root=None):
        root = root or self.root
        return {str(p.relative_to(root)): (review.digest(p.read_bytes()), p.stat().st_mtime_ns)
                for p in root.rglob('*') if p.is_file()}

    def test_complete_pass_deduplicates_without_writes_or_identity_output(self):
        self.export()
        self.export(name='backups/copy.json')
        before = self.snapshot()
        result = blind.audit(self.root)
        self.assertEqual(before, self.snapshot())
        self.assertEqual([result[k] for k in ('total', 'missing', 'blind_positive',
                         'blind_negative', 'blind_uncertain', 'invalid')], [3, 0, 1, 2, 0, 0])
        self.assertTrue(result['validation_ready'])
        self.assertFalse(result['training_eligible'])
        self.assertIn('cannot prove', result['limitation'])
        output = json.dumps(result)
        for private in ('PRIVATE_REVIEWER', 'PRIVATE_VERSION', 'live_003', 'Synthetic quote', 'heldout'):
            self.assertNotIn(private, output)

    def test_missing_uncertain_and_assisted_are_not_ready_but_exit_zero(self):
        for mode in ('missing', 'uncertain', 'assisted'):
            with self.subTest(mode=mode):
                document = copy.deepcopy(self.document)
                if mode == 'missing':
                    document['decisions'].pop()
                elif mode == 'uncertain':
                    document['decisions'][0]['decision'] = 'uncertain'
                else:
                    p = json.loads(document['decisions'][0]['notes'].split('\n')[0])
                    p['review_mode'] = 'ai_assisted'
                    document['decisions'][0]['notes'] = json.dumps(p)
                self.export(document)
                output = io.StringIO()
                with redirect_stdout(output):
                    self.assertEqual(blind.main(['--data-dir', str(self.root)]), 0)
                result = json.loads(output.getvalue())
                self.assertFalse(result['validation_ready'])
                self.assertEqual(result[{'missing': 'missing', 'uncertain': 'blind_uncertain',
                                         'assisted': 'invalid'}[mode]], 1)

    def test_exact_provenance_schema_bindings_and_strict_first_line(self):
        changes = [dict(review_mode='ai_assisted'), dict(action='explicit_accept_ai'),
                   dict(annotation_source='ai_suggested'), dict(model='other'),
                   dict(suggestion_sha256='0' * 64), dict(manifest_sha256='stale'),
                   dict(reviewer='other'), dict(annotation_version='other'),
                   dict(evidence_quote='different'), dict(ai_decision='negative'),
                   dict(ai_reason='hidden'), dict(votes={}), dict(extra=True)]
        for change in changes + ['missing', 'duplicate', 'nan', 'multiline', 'evidence']:
            with self.subTest(change=change):
                document = copy.deepcopy(self.document)
                d = document['decisions'][0]
                first = d['notes'].split('\n')[0]
                if isinstance(change, dict):
                    d['notes'] = json.dumps(dict(json.loads(first), **change))
                elif change == 'missing':
                    p = json.loads(first)
                    del p['model']
                    d['notes'] = json.dumps(p)
                elif change == 'duplicate':
                    d['notes'] = first[:-1] + ', "review_mode":"blind"}'
                elif change == 'nan':
                    d['notes'] = '{"model": NaN}'
                elif change == 'multiline':
                    d['notes'] = json.dumps(json.loads(first), indent=2)
                else:
                    d['evidence'] = 'Different evidence'
                self.export(document)
                result = blind.audit(self.root)
                self.assertEqual(result['invalid'], 1)
                self.assertFalse(result['validation_ready'])

    def test_hash_binds_actual_consensus_bytes_not_reserialized_json(self):
        self.export()
        self.source.write_bytes(self.source.read_bytes() + b'\n')
        result = blind.audit(self.root)
        self.assertEqual(result['invalid'], 3)
        self.assertFalse(result['validation_ready'])

    def test_invalid_inputs_error_exit_and_do_not_echo_private_context(self):
        self.export()
        bad = copy.deepcopy(self.document)
        bad['decisions'][0]['decision'] = 'negative'
        self.export(bad, 'PRIVATE_REVIEWER_conflict.json')
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(blind.main(['--data-dir', str(self.root)]), 1)
        result = json.loads(output.getvalue())
        self.assertFalse(result['validation_ready'])
        self.assertNotIn('PRIVATE_REVIEWER', output.getvalue())
        self.assertNotIn('live_003', output.getvalue())

    def test_invalid_consensus_input_is_not_a_valid_incomplete_audit(self):
        self.source.write_text('{"PRIVATE_REVIEWER": NaN}', encoding='utf-8')
        with self.assertRaises(ValueError):
            blind.audit(self.root)

    def test_empty_human_intake(self):
        result = blind.audit(self.root)
        self.assertEqual(result['missing'], 3)
        self.assertEqual(result['invalid'], 0)
        self.assertFalse(result['validation_ready'])

    def test_real_cli_read_only_safe_json(self):
        repo = Path(__file__).resolve().parents[2]
        data = repo / 'data'
        if not data.is_dir():
            self.skipTest('Real data not installed')
        roots = [data / name for name in ('Data_label_review', 'Data_text_release',
                                         'Data_consensus_suggestions')]
        before = {str(root): self.snapshot(root) for root in roots}
        completed = subprocess.run([sys.executable, '-m', 'training.src.data.blind_validation',
                                    '--data-dir', str(data)], cwd=repo, capture_output=True,
                                   text=True, check=False)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
        result = json.loads(completed.stdout)
        self.assertEqual(result['live_id'], 'live_004')
        self.assertFalse(result['training_eligible'])
        self.assertEqual(set(result), {'live_id', 'total', 'missing', 'blind_positive',
                         'blind_negative', 'blind_uncertain', 'invalid', 'validation_ready',
                         'training_eligible', 'limitation'})
        self.assertEqual(before, {str(root): self.snapshot(root) for root in roots})


if __name__ == '__main__':
    unittest.main()
