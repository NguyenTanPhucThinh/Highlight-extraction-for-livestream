"""Synthetic multi-export ingestion: no mtime precedence or label publication."""
import copy
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import unittest

from training.src.data import review, review_progress


class ReviewProgressTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        release = self.root / 'Data_text_release/v1'
        artifacts = {}
        for live_id in ('live_001', 'live_002'):
            annotation = {'source_hashes': {'source.json': 'abc'}, 'products': [],
                          'segments': [{'type': 'product', 'start_idx': 0, 'end_idx': 0}],
                          'quarantined_segment_indices': [1]}
            rows = [{'segment_idx': i, 'live_id': live_id, 'text': 'synthetic text',
                     'start': i * 2, 'end': i * 2 + 1, 'context_run_id': f'run{i}'}
                    for i in (0, 2, 3)]
            seeds = [{'segment_idx': i, 'label': 1 if i == 0 else -1} for i in range(4)]
            artifacts.update({f'annotations/{live_id}.json': json.dumps(annotation),
                              f'transcripts/{live_id}.jsonl': '\n'.join(map(json.dumps, rows)),
                              f'reviews/{live_id}.jsonl': '\n'.join(map(json.dumps, seeds))})
        for name, text in artifacts.items():
            path = release / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(text.encode())
        manifest = {'release_version': 'v1', 'text_only_review_ready': True,
                    'source_parity_verified': True, 'training_eligible': False,
                    'lives': [{'live_id': live_id} for live_id in ('live_001', 'live_002')],
                    'artifacts': [{'path': name, 'sha256': review.digest(text.encode())}
                                  for name, text in artifacts.items()]}
        (release / 'dataset_manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
        self.packets = review.load_release(self.root)

    def document(self, live_id='live_001', decisions=()):
        packet = self.packets[live_id]
        document = {key: packet[key] for key in ('review_version', 'release_version', 'live_id',
                                               'manifest_sha256', 'source_hashes', 'input_hashes')}
        return copy.deepcopy(dict(document, reviewer='Human A', annotation_version='review-1',
                                  decisions=list(decisions)))

    def decision(self, idx=0, label='positive', hard=False):
        return {'segment_idx': idx, 'decision': label, 'notes': '',
                'evidence': 'Human rationale', 'hard_negative': hard}

    def export(self, name, document):
        path = self.root / 'Data_label_review' / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document), encoding='utf-8')
        return path

    def snapshot(self):
        return {str(path.relative_to(self.root)): (path.read_bytes(), path.stat().st_mtime_ns)
                for path in self.root.rglob('*') if path.is_file()}

    def test_reserved_holdout_not_in_development(self):
        self.export('blind-test-v1/wrong.json', self.document())
        with self.assertRaisesRegex(ValueError, 'Reserved blind test'):
            review_progress.collect_progress(self.root)

    def test_realistic_recursive_snapshots_no_double_count_and_read_only(self):
        first = self.document(decisions=[self.decision()])
        a = self.export('backups/early.json', first)
        self.export('duplicate.JSON', first)
        b = self.export('v1/new.json', self.document(decisions=[self.decision(), self.decision(2, 'negative', True)]))
        self.export('partial/disjoint.json', self.document(decisions=[self.decision(3, 'uncertain')]))
        self.export('other.json', self.document('live_002', [self.decision(2, 'negative')]))
        # Deliberately make the smaller snapshot newer. Ordering is irrelevant.
        os.utime(a, (2000000000, 2000000000))
        os.utime(b, (1000000000, 1000000000))
        before = self.snapshot()
        result = review_progress.collect_progress(self.root)
        self.assertEqual(before, self.snapshot())
        self.assertEqual(result['export_count'], 5)
        totals = result['totals']
        self.assertEqual([totals[k] for k in ('human_positive', 'human_negative', 'human_uncertain',
                                            'human_missing', 'quarantined_excluded')], [1, 2, 1, 2, 2])
        self.assertEqual(totals['human_hard_negative'], 1)
        self.assertEqual(result['lives'][0]['reviewed'], 3)
        self.assertTrue(result['lives'][0]['review_complete'])
        self.assertFalse(result['lives'][0]['resolved_review_complete'])
        self.assertTrue(totals['two_class_available'])
        self.assertEqual(totals['two_class_blockers'], [])
        self.assertTrue(result['lives'][1]['two_class_blockers'])
        self.assertTrue(totals['evaluation_blockers'])
        self.assertFalse(result['training_eligible'])
        self.assertTrue(all(not live['training_eligible'] for live in result['lives']))
        self.assertEqual(result['exports'][0]['sha256'], review.digest(a.read_bytes()))

    def test_empty_intake_does_not_count_legacy_hints(self):
        before = self.snapshot()
        result = review_progress.collect_progress(self.root)
        self.assertEqual(before, self.snapshot())
        self.assertEqual(result['export_count'], 0)
        self.assertEqual(result['totals']['human_missing'], 6)
        self.assertEqual(result['totals']['human_positive'], 0)
        self.assertEqual(result['totals']['human_negative'], 0)
        self.assertEqual(len(result['totals']['two_class_blockers']), 2)
        self.assertIsNone(result['lives'][0]['reviewer'])

    def test_complete_two_class_review_is_not_training_or_evaluation_eligibility(self):
        for live_id in self.packets:
            self.export(f'{live_id}.json', self.document(live_id, [self.decision(),
                        self.decision(2, 'negative'), self.decision(3, 'negative')]))
        totals = review_progress.collect_progress(self.root)['totals']
        self.assertTrue(totals['resolved_review_complete'])
        self.assertTrue(totals['two_class_available'])
        self.assertFalse(totals['review_blockers'])
        self.assertTrue(totals['evaluation_blockers'])
        self.assertFalse(totals['training_eligible'])
        self.assertFalse(totals['event_scoring_eligible'])

    def test_conflicts_never_pick_newest_or_first(self):
        self.export('base.json', self.document(decisions=[self.decision(2, 'negative')]))
        for change in ({'decision': 'uncertain'}, {'evidence': 'Different rationale'},
                       {'notes': 'Changed note'}, {'hard_negative': True}):
            with self.subTest(change=change):
                conflicting = dict(self.decision(2, 'negative'), **change)
                self.export('nested/conflict.json', self.document(decisions=[conflicting]))
                before = self.snapshot()
                with self.assertRaisesRegex(ValueError, 'Conflicting decision'):
                    review_progress.collect_progress(self.root)
                self.assertEqual(before, self.snapshot())

    def test_identity_and_annotation_version_mixing_even_disjoint_or_empty(self):
        self.export('base.json', self.document(decisions=[self.decision()]))
        for key in ('reviewer', 'annotation_version'):
            with self.subTest(key=key):
                document = self.document()
                document[key] = 'different'
                self.export('other.json', document)
                with self.assertRaisesRegex(ValueError, 'Identity/version mixing'):
                    review_progress.collect_progress(self.root)

    def test_different_lives_can_have_different_reviewers(self):
        self.export('a.json', self.document())
        document = self.document('live_002')
        document.update(reviewer='Human B', annotation_version='review-2')
        self.export('b.json', document)
        self.assertEqual(review_progress.collect_progress(self.root)['export_count'], 2)

    def test_validation_reuses_review_boundary_and_stale_hashes(self):
        cases = [dict(self.document(), **{key: value}) for key, value in (
            ('manifest_sha256', 'stale'), ('source_hashes', {}), ('input_hashes', {}),
            ('review_version', 'other'), ('release_version', 'v2'), ('live_id', 'unknown'),
            ('live_id', []), ('reviewer', ''), ('annotation_version', ''), ('decisions', {}))]
        cases += [self.document(decisions=decisions) for decisions in (
            [self.decision(), self.decision()], [self.decision(1)], [self.decision(2)],
            [self.decision(True)], [dict(self.decision(), evidence='')],
            [self.decision(0, 'positive', True)])]
        for document in cases:
            with self.subTest(document=document):
                self.export('bad.json', document)
                with self.assertRaises(ValueError):
                    review_progress.collect_progress(self.root)

    def test_malformed_and_duplicate_keys_abort_without_partial_totals(self):
        self.export('valid.json', self.document(decisions=[self.decision()]))
        path = self.export('bad.json', {})
        for text in ('{', '[]', 'null', '1', '{"live_id":"live_001","live_id":"live_001"}',
                     json.dumps(self.document()).replace('"source.json": "abc"',
                                                         '"source.json": "abc", "source.json": "abc"')):
            with self.subTest(text=text):
                path.write_text(text, encoding='utf-8')
                with redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(review_progress.main(['--data-dir', str(self.root)]), 1)
                result = json.loads(output.getvalue())
                self.assertIn('error', result)
                self.assertNotIn('totals', result)
                self.assertFalse(result['training_eligible'])
        path.write_bytes(b'\xff')
        with self.assertRaises(ValueError):
            review_progress.collect_progress(self.root)

    def test_tampered_release_rejected_before_ingestion(self):
        self.export('valid.json', self.document())
        (self.root / 'Data_text_release/v1/transcripts/live_001.jsonl').write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'Stale release'):
            review_progress.collect_progress(self.root)

    def test_cli_reports_json_read_only(self):
        self.export('v1/human.json', self.document(decisions=[self.decision()]))
        before = self.snapshot()
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(review_progress.main(['--data-dir', str(self.root)]), 0)
        self.assertEqual(json.loads(output.getvalue())['totals']['human_positive'], 1)
        self.assertEqual(before, self.snapshot())


if __name__ == '__main__':
    unittest.main()
