import unittest
from training.src.data.pilot_errors import profile, TRAIN


class ErrorTests(unittest.TestCase):
    def test_direction_and_abstention(self):
        rows = [dict(live_id=l,segment_idx=i,text='x',before='',after='') for l in TRAIN for i in range(10)]
        labels = {(l,i):'positive' if i==0 else 'negative' for l in TRAIN for i in range(10)}
        hints = {}
        for l,i in labels:
            d = 'negative' if i==0 else 'positive' if i<3 else 'uncertain'
            hints[l,i] = dict(segment_idx=i,decision=d,annotation_source='ai_suggested',
                              votes=dict.fromkeys(['Brain','Worker','Tester'],d))
        result = profile(rows,labels,hints)
        self.assertEqual(result['per_live'][TRAIN[0]],dict(tp=0,tn=0,fp=2,fn=1,abstain=7))
        self.assertEqual(result['profiles']['wrong']['n'],15)
        self.assertNotIn('text',result['errors'][0])
        with self.assertRaises(ValueError):
            profile(rows[:-1],labels,hints)
