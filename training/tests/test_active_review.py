"""Synthetic release/export tests for the read-only active-learning boundary."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from training.src.data import active_review, review


class ActiveReviewTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        artifacts = {}
        self.lives = ['live_001', 'live_002', 'live_003', 'live_004']
        for live in self.lives:
            annotation = {'source_hashes': {'source': 'abc'}, 'products': [],
                          'segments': [{'type': 'product', 'start_idx': 0, 'end_idx': 6}],
                          'quarantined_segment_indices': [7]}
            texts = ['buy amazing deal', 'ordinary unrelated chatter', 'ambiguous decision',
                     'buy ordinary deal', 'ordinary chatter deal', 'buy amazing chatter',
                     'another missing sample']
            rows = [{'live_id': live, 'segment_idx': idx, 'text': text,
                     'context_run_id': 'run', 'start': idx, 'end': idx + 1}
                    for idx, text in enumerate(texts)]
            if live in ('live_003', 'live_004'):
                for row in rows:
                    row['text'] = 'HELDOUT_ONLY_SECRET'
            seeds = [{'segment_idx': idx, 'label': 1} for idx in range(8)]
            artifacts.update({f'annotations/{live}.json': json.dumps(annotation),
                              f'transcripts/{live}.jsonl': '\n'.join(map(json.dumps, rows)),
                              f'reviews/{live}.jsonl': '\n'.join(map(json.dumps, seeds))})
        release = self.root / 'Data_text_release/v1'
        for name, text in artifacts.items():
            path = release / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(text.encode())
        manifest = {'release_version': 'v1', 'text_only_review_ready': True,
                    'source_parity_verified': True, 'training_eligible': False,
                    'lives': [{'live_id': live} for live in self.lives],
                    'artifacts': [{'path': name, 'sha256': review.digest(text.encode())}
                                  for name, text in artifacts.items()]}
        (release / 'dataset_manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
        self.packets = review.load_release(self.root)

    def export(self, live, decisions, name=None):
        document = {key: self.packets[live][key] for key in (
            'review_version', 'release_version', 'live_id', 'manifest_sha256',
            'source_hashes', 'input_hashes')}
        document.update(reviewer='PRIVATE_REVIEWER', annotation_version='human-v1',
                        decisions=[{'segment_idx': idx, 'decision': label, 'notes': '',
                                    'evidence': 'PRIVATE_EVIDENCE', 'hard_negative': False}
                                   for idx, label in decisions])
        path = self.root / 'Data_label_review' / (name or f'{live}.json')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document), encoding='utf-8')
        return path

    def select(self, **kwargs):
        return active_review.select_queue(self.root, 'live_003', 'live_004', **kwargs)

    def snapshot(self):
        return {str(p.relative_to(self.root)): (p.read_bytes(), p.stat().st_mtime_ns)
                for p in self.root.rglob('*') if p.is_file()}

    def confirmed(self):
        self.export('live_001', [(0, 'positive'), (1, 'negative'), (2, 'uncertain')])

    def test_no_legacy_or_heldout_labels_rescue_missing_training_classes(self):
        self.export('live_003', [(0, 'positive'), (1, 'negative')])
        for decisions, expected in (([], 2), ([(0, 'positive')], 1),
                                    ([(1, 'negative')], 1)):
            with self.subTest(decisions=decisions):
                self.export('live_001', decisions)
                with patch.object(active_review, '_model') as model:
                    result = self.select()
                model.assert_not_called()
                self.assertEqual(len(result['blockers']), expected)
                self.assertEqual(result['queue'], [])
                self.assertFalse(result['training_eligible'])

    def test_real_model_deterministic_round_robin_read_only(self):
        self.confirmed()
        self.export('live_003', [(0, 'positive'), (1, 'negative')])
        before = self.snapshot()
        result = self.select(limit=25)
        self.assertEqual(result, self.select(limit=25))
        self.assertEqual(before, self.snapshot())
        self.assertEqual((result['positive_count'], result['negative_count']), (1, 1))
        self.assertEqual(result['candidate_count'], 11)
        queue = result['queue']
        self.assertEqual([r['live_id'] for r in queue[:8]], ['live_001', 'live_002'] * 4)
        self.assertEqual(len({(r['live_id'], r['segment_idx']) for r in queue}), 11)
        for live in result['train_lives']:
            scores = [r['score'] for r in queue if r['live_id'] == live]
            self.assertEqual(scores, sorted(scores))
        for row in queue:
            self.assertEqual(set(row), {'live_id', 'segment_idx', 'score'})
            self.assertLessEqual(row['score'], 0.5)
            self.assertGreaterEqual(row['score'], 0)
            self.assertNotEqual(row['segment_idx'], 7)
            if row['live_id'] == 'live_001':
                self.assertNotIn(row['segment_idx'], (0, 1, 2))
        self.assertEqual(self.select(limit=3)['queue'], queue[:3])
        self.assertEqual(self.select(limit=0)['queue'], [])

    def test_mixed_exact_blocks_and_exhaustion(self):
        rows = [{'live_id': 'live_001', 'segment_idx': idx, 'score': idx / 100}
                for idx in range(14)]
        before = list(rows)
        ordered = active_review._mixed_order(rows, 'live_001', 363)
        self.assertEqual([row['segment_idx'] for row in ordered],
                         [0, 1, 2, 4, 8, 3, 5, 6, 12, 7, 9, 10, 11, 13])
        self.assertEqual(rows, before)
        self.assertEqual(len({row['segment_idx'] for row in ordered}), 14)
        for size in range(15):
            subset = rows[:size]
            result = active_review._mixed_order(subset, 'live_001', 363)
            self.assertEqual(sorted(row['segment_idx'] for row in result), list(range(size)))
            self.assertEqual(result, active_review._mixed_order(subset, 'live_001', 363))

    def test_mixed_deterministic_coverage_round_robin_and_default_unchanged(self):
        self.confirmed()
        before = self.snapshot()
        default = self.select()
        self.assertEqual(default, self.select(mixed_seed=None))
        self.assertNotIn('mixed_seed', default)
        result = self.select(mixed_seed=363)
        self.assertEqual(result, self.select(mixed_seed=363))
        self.assertEqual(result['mixed_seed'], 363)
        self.assertIn('SHA256', result['selection'])
        queue = result['queue']
        self.assertEqual([row['live_id'] for row in queue[:8]], ['live_001', 'live_002'] * 4)
        self.assertEqual({(r['live_id'], r['segment_idx']) for r in queue},
                         {(r['live_id'], r['segment_idx']) for r in default['queue']})
        self.assertEqual(len(queue), 11)
        for row in queue:
            self.assertEqual(set(row), {'live_id', 'segment_idx', 'score'})
        for limit in (0, 1, 7, 10, 25):
            self.assertEqual(self.select(mixed_seed=363, limit=limit)['queue'], queue[:limit])
        args = ['--data-dir', str(self.root), '--mixed-seed', '363',
                '--test-live', 'live_003', '--validation-live', 'live_004', '--limit', '25']
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(active_review.main(args), 0)
        self.assertEqual(json.loads(output.getvalue()), result)
        self.assertEqual(before, self.snapshot())
        for seed in (True, '363', 3.63):
            with self.assertRaises(ValueError):
                self.select(mixed_seed=seed)

    def test_fit_and_score_inputs_are_strictly_train_only(self):
        self.confirmed()
        real_model = active_review._model()
        with patch.object(real_model, 'fit', wraps=real_model.fit) as fit:
            with patch.object(real_model, 'predict_proba', wraps=real_model.predict_proba) as predict:
                with patch.object(active_review, '_model', return_value=real_model):
                    self.select()
        self.assertEqual(fit.call_args.args, (['buy amazing deal', 'ordinary unrelated chatter'], [1, 0]))
        scored = predict.call_args.args[0]
        self.assertEqual(len(scored), 11)
        self.assertNotIn('HELDOUT_ONLY_SECRET', scored)
        vocabulary = real_model.idf
        for word in ('heldout_only_secret', 'missing', 'ambiguous'):
            self.assertNotIn(('word', word), vocabulary)
        expected = set()
        for text in fit.call_args.args[0]:
            expected.update(real_model._counts(text))
        self.assertEqual(set(vocabulary), expected)

    def test_duplicate_and_disjoint_exports_reuse_merge_and_conflicts_fail_closed(self):
        self.export('live_001', [(0, 'positive')])
        self.export('live_001', [(0, 'positive')], 'nested/duplicate.json')
        self.export('live_001', [(1, 'negative')], 'nested/disjoint.json')
        self.assertEqual(self.select()['positive_count'], 1)
        # Even a held-out conflict must reject the entire batch before fitting.
        self.export('live_003', [(0, 'positive')])
        self.export('live_003', [(0, 'negative')], 'nested/conflict.json')
        with patch.object(active_review, '_model') as model:
            with self.assertRaisesRegex(ValueError, 'Conflicting'):
                self.select()
        model.assert_not_called()

    def test_invalid_training_text_reports_counts_without_queue(self):
        self.confirmed()
        before = self.snapshot()
        model = active_review._model()
        with patch.object(model, 'fit', side_effect=ValueError('empty vocabulary')):
            with patch.object(active_review, '_model', return_value=model):
                result = self.select()
        self.assertEqual((result['positive_count'], result['negative_count']), (1, 1))
        self.assertEqual(result['candidate_count'], 11)
        self.assertEqual(result['queue'], [])
        self.assertTrue(result['blockers'])
        self.assertFalse(result['training_eligible'])
        self.assertEqual(before, self.snapshot())

    def test_quarantined_and_stale_exports_rejected(self):
        for idx in (7, 99):
            self.export('live_001', [(idx, 'negative')])
            with self.assertRaises(ValueError):
                self.select()
        path = self.export('live_001', [(0, 'positive')])
        document = json.loads(path.read_text())
        document['manifest_sha256'] = 'stale'
        path.write_text(json.dumps(document))
        with self.assertRaises(ValueError):
            self.select()

    def test_split_required_distinct_existing_and_limit_valid(self):
        for test, validation in (('live_003', 'live_003'), ('unknown', 'live_004')):
            with self.assertRaises(ValueError):
                active_review.select_queue(self.root, test, validation)
        with self.assertRaises(ValueError):
            self.select(limit=-1)
        for args in ([], ['--test-live', 'live_003']):
            with self.assertRaises(SystemExit):
                active_review.main(args)

    def test_cli_json_privacy_and_blocked_status(self):
        args = ['--data-dir', str(self.root), '--test-live', 'live_003',
                '--validation-live', 'live_004', '--limit', '2']
        for confirmed, code in ((False, 1), (True, 0)):
            if confirmed:
                self.confirmed()
            before = self.snapshot()
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(active_review.main(args), code)
            result = json.loads(output.getvalue())
            self.assertFalse(result['training_eligible'])
            self.assertEqual(before, self.snapshot())
            for private in ('PRIVATE', 'buy amazing', 'HELDOUT', 'reviewer', 'evidence'):
                self.assertNotIn(private, output.getvalue())
        self.export('live_003', [(7, 'positive')])
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(active_review.main(args), 1)
        self.assertEqual(json.loads(output.getvalue())['queue'], [])


class SparseReviewModelTests(unittest.TestCase):
    def test_known_direction_loss_decreases_and_repeatability(self):
        texts = ['excellent wonderful bargain', 'excellent wonderful bargain',
                 'boring irrelevant chatter', 'boring irrelevant chatter']
        labels = [1, 1, 0, 0]
        model = active_review.SparseReviewModel().fit(texts, labels)
        positive, negative = model.predict_proba([texts[0], texts[2]])
        self.assertGreater(positive, 0.7)
        self.assertLess(negative, 0.3)
        self.assertLess(model.final_loss, model.initial_loss)
        other = active_review.SparseReviewModel().fit(texts, labels)
        self.assertEqual(model.weights, other.weights)
        self.assertEqual(model.bias, other.bias)
        reversed_model = active_review.SparseReviewModel().fit(texts, [0, 0, 1, 1])
        self.assertAlmostEqual(reversed_model.predict_proba([texts[0]])[0], 1 - positive)

    def test_oov_empty_input_and_prediction_are_read_only(self):
        model = active_review.SparseReviewModel().fit(['alpha sale', 'beta talk'], [1, 0])
        before = (dict(model.idf), dict(model.weights), model.bias)
        self.assertEqual(model._vector('漢字未知'), {})
        self.assertEqual(model._vector(''), {})
        for probability in model.predict_proba(['漢字未知', '']):
            self.assertAlmostEqual(probability, 0.5)
        self.assertEqual(before, (model.idf, model.weights, model.bias))
        # Unknown-only input contributes no normalization mass or new features.
        self.assertTrue(all(key in model.idf for key in model._vector('alpha 漢字未知')))

    def test_smoothed_idf_sublinear_tf_and_normalization(self):
        import math
        model = active_review.SparseReviewModel().fit(['sale sale', 'sale talk'], [1, 0])
        self.assertEqual(model.idf[('word', 'sale')], 1.0)
        self.assertAlmostEqual(model.idf[('word', 'talk')], 1 + math.log(3 / 2))
        vector = model._vector('sale sale talk')
        self.assertAlmostEqual(sum(x * x for x in vector.values()), 1)
        self.assertAlmostEqual(vector[('word', 'sale')] / vector[('word', 'talk')],
                               (1 + math.log(2)) / model.idf[('word', 'talk')])
        self.assertIn(('bigram', 'sale', 'sale'), model.idf)
        self.assertIn(('char', 'sal'), model.idf)

    def test_analytic_gradient_matches_finite_difference_including_l2_and_bias(self):
        model = active_review.SparseReviewModel(steps=1).fit(['sale deal', 'idle talk'], [1, 0])
        vectors = [model._vector(text) for text in ['sale deal', 'idle talk']]
        labels = [1, 0]
        _, gradient, bias_gradient = model._objective_gradient(vectors, labels)
        epsilon = 1e-6
        for key in model.weights:
            original = model.weights[key]
            model.weights[key] = original + epsilon
            upper = model._objective_gradient(vectors, labels)[0]
            model.weights[key] = original - epsilon
            lower = model._objective_gradient(vectors, labels)[0]
            model.weights[key] = original
            self.assertAlmostEqual(gradient[key], (upper - lower) / (2 * epsilon), places=7)
        model.bias += epsilon
        upper = model._objective_gradient(vectors, labels)[0]
        model.bias -= 2 * epsilon
        lower = model._objective_gradient(vectors, labels)[0]
        self.assertAlmostEqual(bias_gradient, (upper - lower) / (2 * epsilon), places=7)

    def test_invalid_fit_and_unfitted_prediction_fail_closed(self):
        for texts, labels in ((['x'], [1]), (['x', 'y'], [0]), (['', ''], [0, 1])):
            with self.assertRaises(ValueError):
                active_review.SparseReviewModel().fit(texts, labels)
        with self.assertRaises(ValueError):
            active_review.SparseReviewModel().predict_proba(['test'])
        self.assertEqual(active_review.SparseReviewModel._sigmoid(1000), 1)
        self.assertEqual(active_review.SparseReviewModel._sigmoid(-1000), 0)


if __name__ == '__main__':
    unittest.main()
