"""Offline review boundary and loss-of-work regression tests."""
import json
from pathlib import Path
import tempfile
import unittest

from training.src.data import review


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        release = self.root / 'Data_text_release/v1'
        annotation = {'source_hashes': {'source.json': 'abc'}, 'products': [],
                      'segments': [{'type': 'product', 'start_idx': 0, 'end_idx': 0}],
                      'quarantined_segment_indices': [1]}
        rows = [{'segment_idx': i, 'live_id': 'live_001', 'text': '</script><img onerror=alert(1)>',
                 'start': i * 2, 'end': i * 2 + 1, 'context_run_id': f'run{i}'} for i in (0, 2)]
        seeds = [{'segment_idx': i, 'label': 1 if i == 0 else -1} for i in (0, 1, 2)]
        artifacts = {'annotations/live_001.json': json.dumps(annotation),
                     'transcripts/live_001.jsonl': '\n'.join(map(json.dumps, rows)),
                     'reviews/live_001.jsonl': '\n'.join(map(json.dumps, seeds))}
        for name, text in artifacts.items():
            path = release / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(text.encode('utf-8'))
        manifest = {'release_version': 'v1', 'text_only_review_ready': True,
                    'source_parity_verified': True, 'training_eligible': False,
                    'lives': [{'live_id': 'live_001'}],
                    'artifacts': [{'path': name, 'sha256': review.digest(text.encode())}
                                  for name, text in artifacts.items()]}
        (release / 'dataset_manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
        self.packet = review.load_release(self.root)['live_001']
        self.document = {k: self.packet[k] for k in ('review_version', 'release_version', 'live_id',
                                                   'manifest_sha256', 'source_hashes', 'input_hashes')}
        self.document.update(reviewer='Human A', annotation_version='review-1', decisions=[])

    def decision(self, idx=0, label='positive', hard=False):
        return {'segment_idx': idx, 'decision': label, 'notes': '',
                'evidence': 'Explicit human rationale', 'hard_negative': hard}

    def test_progress_never_promotes_to_training(self):
        empty = review.validate_decisions(self.packet, self.document)
        self.assertEqual(empty['remaining'], 2)
        self.assertFalse(empty['review_complete'])
        self.document['decisions'] = [self.decision(), self.decision(2, 'negative', True)]
        result = review.validate_decisions(self.packet, self.document)
        self.assertTrue(result['resolved_review_complete'])
        self.assertFalse(result['training_eligible'])
        self.assertEqual(result['counts']['hard_negative'], 1)

    def test_fail_closed_decisions(self):
        cases = [[self.decision(), self.decision()], [self.decision(1)],
                 [self.decision(2)], [self.decision(0, 'positive', True)],
                 [self.decision(True)], [dict(self.decision(), evidence='')],
                 [dict(self.decision(), decision='unlabeled')],
                 [dict(self.decision(), hard_negative=1)]]
        for decisions in cases:
            with self.subTest(decisions=decisions), self.assertRaises(ValueError):
                review.validate_decisions(self.packet, dict(self.document, decisions=decisions))

    def test_stale_identity_and_fields(self):
        for key, value in [('reviewer', ''), ('annotation_version', ''),
                           ('manifest_sha256', 'stale'), ('source_hashes', {}),
                           ('input_hashes', {}), ('review_version', 'other')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                review.validate_decisions(self.packet, dict(self.document, **{key: value}))
        with self.assertRaises(ValueError):
            review.validate_decisions(self.packet, dict(self.document, training_eligible=True))

    def test_uncertain_is_not_resolved(self):
        self.document['decisions'] = [self.decision(), self.decision(2, 'uncertain')]
        result = review.validate_decisions(self.packet, self.document)
        self.assertTrue(result['review_complete'])
        self.assertFalse(result['resolved_review_complete'])

    def test_generate_escaped_idempotent_and_no_overwrite(self):
        result = review.generate(self.root)
        self.assertEqual(result['human_decisions_prefilled'], 0)
        path = self.root / 'Data_label_review/v1/live_001.html'
        content = path.read_bytes()
        self.assertNotIn(b'</script><img', content)
        self.assertIn(b'\\u003c/script\\u003e', content)
        self.assertIn(b"connect-src 'none'", content)
        self.assertIn(b'textContent=r.text', content)
        self.assertIn(b'decisions:[]', content)
        review.generate(self.root)
        self.assertEqual(path.read_bytes(), content)
        path.write_text('human workspace', encoding='utf-8')
        with self.assertRaises(ValueError):
            review.generate(self.root)
        self.assertEqual(path.read_text(), 'human workspace')

    def test_tampered_release(self):
        path = self.root / 'Data_text_release/v1/transcripts/live_001.jsonl'
        path.write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'Stale release'):
            review.generate(self.root)
        self.assertFalse((self.root / 'Data_label_review').exists())

    def test_cli_import_read_only_and_duplicate_json(self):
        path = self.root / 'export.json'
        path.write_text(json.dumps(self.document), encoding='utf-8')
        before = path.read_bytes()
        self.assertEqual(review.main(['--data-dir', str(self.root), '--import-json', str(path)]), 0)
        self.assertEqual(path.read_bytes(), before)
        path.write_text('{"live_id":"live_001","live_id":"live_002"}', encoding='utf-8')
        self.assertEqual(review.main(['--data-dir', str(self.root), '--import-json', str(path)]), 1)


if __name__ == '__main__':
    unittest.main()
