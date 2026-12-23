import unittest
from pathlib import Path
from training.src.data.silver_audit import vote, actions, MODELS


class AuditTests(unittest.TestCase):
    def test_vote(self):
        row = dict(votes=dict(zip(MODELS,['positive','negative','uncertain'])),
                   decision='uncertain', annotation_source='ai_suggested')
        self.assertEqual(vote(row), ('uncertain',1))
        row['votes']['Worker'] = 'positive'
        with self.assertRaises(ValueError):
            vote(row)
        row['decision'] = 'positive'
        self.assertEqual(vote(row), ('positive',2))
        row['votes']['Tester'] = 'positive'
        self.assertEqual(vote(row), ('positive',3))
        del row['votes']['Tester']
        with self.assertRaises(ValueError):
            vote(row)

    @unittest.skipUnless(Path('data/Data_parquet/assisted-v1').exists(), 'Private assisted-v1 snapshot not installed')
    def test_blind_payload(self):
        from training.src.data.silver_blind import packet, render
        from collections import Counter
        from training.src.data.group_generalization import TRAIN
        data = packet(Path('data'))
        self.assertEqual(Counter(r['live_id'] for r in data['rows']), {k:10 for k in TRAIN})
        for row in data['rows']:
            self.assertEqual(set(row), {'live_id','segment_idx','before','text','after'})
        self.assertEqual(render({'text':'</script>'}).count('</script>'),1)

    def test_reject_non_train_before_read(self):
        for live in ('live_003','live_004','unknown'):
            with self.assertRaises(ValueError):
                actions(Path('.'),live,{},None,None)
