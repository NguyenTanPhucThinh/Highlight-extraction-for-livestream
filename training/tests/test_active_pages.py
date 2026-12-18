"""Reject unsafe round manifests before publishing a review page."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from training.src.data import active_pages


class RoundGuardTests(unittest.TestCase):
    def test_rejects_invalid_rounds_before_generation(self):
        packets = {live: {'rows': [{'segment_idx': 7}]} for live in ('train', 'test', 'val')}
        item = dict(live_id='train', segment_idx=7)
        plan = dict(test_live='test', validation_live='val', train_lives=['train'],
                    queue=[item], positive_count=1, negative_count=1, training_eligible=False)
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(active_pages.review, 'load_release', return_value=packets), \
                patch.object(active_pages.review_progress, 'collect_progress', return_value={'exports': []}), \
                patch('training.src.data.active_review.select_queue', return_value=plan), \
                patch.object(active_pages.quick_review, 'generate') as publish:
            for update in [dict(mixed_seed=True), dict(mixed_seed='363'), dict(queue=[]), dict(queue=[item, item]), dict(negative_count=0),
                           dict(queue=[dict(item, segment_idx=6)]), dict(training_eligible=True),
                           dict(queue=[dict(item, live_id='val')]), dict(queue=[dict(item, live_id='test')]),
                           dict(test_live='val'), dict(queue=[dict(item, score=0.03)])]:
                with self.subTest(update=update), self.assertRaises(ValueError):
                    active_pages.generate(Path(tmp), dict(plan, **update), 'round-1')
            with self.assertRaises(ValueError):
                active_pages.generate(Path(tmp), plan, '../round-1')
            publish.assert_not_called()
