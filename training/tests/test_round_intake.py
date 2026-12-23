import json
import unittest

from training.tests import test_active_review
from training.tests.check_round_intake import audit


class IntakeTests(unittest.TestCase):
    def test_missing_duplicate_and_reserved_rejected(self):
        fixture = test_active_review.ActiveReviewTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.confirmed()
        root = fixture.root / 'Data_reports'
        root.mkdir()
        plan = dict(test_live='live_003', validation_live='live_004', train_lives=['live_001', 'live_002'])

        def write(n, live, idx):
            item = dict(live_id=live, segment_idx=idx)
            (root / f'round-{n}.json').write_text(json.dumps(dict(plan, queue=[item])))

        write(1, 'live_001', 0)
        for live, idx in [('live_001', 0), ('live_001', 3), ('live_003', 1)]:
            write(2, live, idx)
            with self.assertRaises(ValueError):
                audit(fixture.root, 2)
        write(2, 'live_001', 1)
        self.assertEqual(audit(fixture.root, 2)['labels'], {'negative': 1})
