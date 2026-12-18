"""Read-only table construction, with synthetic releases and optional real counts."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from training.src.data.parquet_inputs import tables
from training.src.data.review import digest, load_release


class ParquetInputsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.annotation = {
            'source_hashes': {'synthetic': 'abc'},
            'products': [{'product_id': 'p1', 'name': 'Product'}],
            'quarantined_segment_indices': [1],
            'segments': [
                {'type': 'product', 'product_id': 'p1', 'start_idx': 0,
                 'end_idx': 2, 'start_sec': 0, 'end_sec': 5},
                {'type': 'highlight', 'start_idx': 0, 'end_idx': 0,
                 'start_sec': 0, 'end_sec': 1}],
        }
        self.rows = [dict(live_id='live_001', segment_idx=i, start=i * 2,
                          end=i * 2 + 1, text='  Ca\u0301  HOA\n tốt  ',
                          context_run_id=f'live_001:{i}', transcript_version='v1',
                          annotation_version='1.0') for i in (0, 2, 3)]
        self.publish()

    def publish(self):
        release = self.root / 'Data_text_release/v1'
        artifacts = {
            'annotations/live_001.json': json.dumps(self.annotation),
            'transcripts/live_001.jsonl': '\n'.join(map(json.dumps, self.rows)),
            'reviews/live_001.jsonl': '\n'.join(json.dumps(dict(segment_idx=i, label=1 if i == 0 else -1))
                                               for i in (0, 1, 2, 3)),
        }
        for name, text in artifacts.items():
            path = release / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(text.encode())
        manifest = dict(release_version='v1', text_only_review_ready=True,
                        source_parity_verified=True, training_eligible=False,
                        lives=[{'live_id': 'live_001'}],
                        artifacts=[dict(path=name, sha256=digest(text.encode()))
                                   for name, text in artifacts.items()])
        (release / 'dataset_manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
        packet = load_release(self.root)['live_001']
        self.document = {key: packet[key] for key in (
            'review_version', 'release_version', 'live_id', 'manifest_sha256',
            'source_hashes', 'input_hashes')}
        self.document.update(reviewer='Synthetic reviewer', annotation_version='review-1', decisions=[])

    def export(self, name='review.json', decisions=None, **changes):
        document = copy.deepcopy(self.document)
        document.update(changes)
        if decisions is not None:
            document['decisions'] = [dict(segment_idx=i, decision=label, notes='',
                                           evidence='Synthetic evidence', hard_negative=False)
                                     for i, label in decisions]
        path = self.root / 'Data_label_review' / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document), encoding='utf-8')
        return path

    def test_schema_normalization_and_missing_rows_are_preserved(self):
        self.export(decisions=[(0, 'positive'), (2, 'negative'), (3, 'uncertain')])
        before = {p.relative_to(self.root): p.read_bytes() for p in self.root.rglob('*') if p.is_file()}
        result = tables(self.root)
        self.assertEqual({key: len(value) for key, value in result.items()},
                         dict(segments=3, products=1, highlights=1, reviews=3))
        segment = result['segments'][0]
        self.assertEqual(set(segment), {'live_id', 'segment_idx', 'start_sec', 'end_sec',
            'duration_sec', 'text_raw', 'text_normalized', 'context_run_id',
            'transcript_version', 'annotation_version', 'audio_available',
            'video_available', 'legacy_positive'})
        self.assertEqual(segment['text_raw'], self.rows[0]['text'])
        self.assertEqual(segment['text_normalized'], 'Cá HOA tốt')
        self.assertIs(segment['legacy_positive'], True)
        self.assertEqual([r['segment_idx'] for r in result['segments']], [0, 2, 3])
        for row in result['segments']:
            self.assertIs(row['audio_available'], False)
            self.assertIs(row['video_available'], False)
            self.assertEqual(row['duration_sec'], 1.0)
            self.assertNotIn('label', row)
        self.assertEqual([r['label'] for r in result['reviews']], [1, 0, -2])
        for row in result['reviews']:
            self.assertEqual(set(row), {'live_id', 'segment_idx', 'label', 'review_status',
                'annotation_source', 'review_mode', 'review_annotation_version'})
            self.assertEqual(row['annotation_source'], 'human_reviewed')
            self.assertEqual(row['review_mode'], 'unknown')
            self.assertEqual(row['review_annotation_version'], 'review-1')
        self.assertEqual(set(result['products'][0]), {'live_id', 'product_id', 'product_name',
                         'start_idx', 'end_idx', 'start_sec', 'end_sec'})
        self.assertEqual(set(result['highlights'][0]), {'live_id', 'highlight_id',
                         'start_idx', 'end_idx', 'start_sec', 'end_sec'})
        self.assertEqual(before, {p.relative_to(self.root): p.read_bytes()
                                 for p in self.root.rglob('*') if p.is_file()})
        self.assertEqual(result, tables(self.root))

    def test_structured_review_mode_and_bad_metadata(self):
        metadata = dict(annotation_source='human_reviewed', review_mode='ai_assisted',
                        manifest_sha256=self.document['manifest_sha256'])
        path = self.export(decisions=[(0, 'positive')])
        document = json.loads(path.read_text(encoding='utf-8'))
        document['decisions'][0]['notes'] = json.dumps(metadata)
        path.write_text(json.dumps(document), encoding='utf-8')
        self.assertEqual(tables(self.root)['reviews'][0]['review_mode'], 'ai_assisted')
        for change in (dict(review_mode='invented'), dict(manifest_sha256='stale'),
                       dict(annotation_source='automatic')):
            document['decisions'][0]['notes'] = json.dumps(dict(metadata, **change))
            path.write_text(json.dumps(document), encoding='utf-8')
            with self.assertRaises(ValueError):
                tables(self.root)

    def test_no_reviews_does_not_invent_labels(self):
        result = tables(self.root)
        self.assertEqual(result['reviews'], [])
        self.assertEqual(len(result['segments']), 3)

    def test_snapshots_deduplicate_and_conflicts_reject(self):
        self.export(decisions=[(0, 'positive')])
        self.export('backup/same.json', decisions=[(0, 'positive'), (2, 'negative')])
        self.assertEqual(len(tables(self.root)['reviews']), 2)
        self.export('conflict.json', decisions=[(0, 'negative')])
        with self.assertRaisesRegex(ValueError, 'Conflicting'):
            tables(self.root)

    def test_stale_review_and_artifact_reject(self):
        self.export(decisions=[(0, 'positive')], annotation_version='')
        with self.assertRaises(ValueError):
            tables(self.root)
        self.export(decisions=[(0, 'positive')])
        path = self.root / 'Data_text_release/v1/transcripts/live_001.jsonl'
        path.write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'Stale release'):
            tables(self.root)

    def test_unknown_and_bad_interval_metadata_reject(self):
        original = copy.deepcopy(self.annotation)
        mutations = [dict(type='unknown'), dict(product_id='missing'),
                     dict(start_idx=True), dict(end_idx=-1), dict(start_sec=-1),
                     dict(end_sec=0)]
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                self.annotation = copy.deepcopy(original)
                self.annotation['segments'][0].update(mutation)
                self.publish()
                with self.assertRaises(ValueError):
                    tables(self.root)
        self.annotation = copy.deepcopy(original)
        self.annotation['segments'].append(copy.deepcopy(original['segments'][0]))
        self.publish()
        with self.assertRaisesRegex(ValueError, 'Overlapping'):
            tables(self.root)

    def test_bad_segment_metadata_reject(self):
        original = copy.deepcopy(self.rows)
        for mutation in (dict(transcript_version=''), dict(annotation_version=None),
                         dict(context_run_id=''), dict(end=-1), dict(text=42)):
            with self.subTest(mutation=mutation):
                self.rows = copy.deepcopy(original)
                self.rows[0].update(mutation)
                self.publish()
                with self.assertRaises(ValueError):
                    tables(self.root)

    def test_highlight_ids_independent_of_annotation_order(self):
        self.annotation['segments'].append(dict(type='highlight', start_idx=2,
                                               end_idx=2, start_sec=4, end_sec=5))
        self.publish()
        first = tables(self.root)['highlights']
        self.annotation['segments'].reverse()
        self.publish()
        self.assertEqual(first, tables(self.root)['highlights'])
        self.assertEqual(len({r['highlight_id'] for r in first}), 2)


class RealParquetInputCountsTests(unittest.TestCase):
    def test_scoped_inventory_read_only_when_available(self):
        root = Path(__file__).resolve().parents[2] / 'data'
        if not (root / 'Data_text_release/v1/dataset_manifest.json').is_file():
            self.skipTest('Local release is not distributed with source')
        result = tables(root)
        self.assertEqual(len(result['segments']), 1370)
        self.assertEqual(len(result['highlights']), 86)
        self.assertEqual(len(result['reviews']), 303)
        # Fourteen identities, fifteen product intervals: live_001 p1 returns.
        self.assertEqual(len(result['products']), 15)
        self.assertEqual(len({(r['live_id'], r['product_id']) for r in result['products']}), 14)
        self.assertEqual({label: sum(r['label'] == label for r in result['reviews'])
                          for label in (1, 0, -2)}, {1: 89, 0: 211, -2: 3})


if __name__ == '__main__':
    unittest.main()
