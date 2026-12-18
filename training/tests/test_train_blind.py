from hashlib import sha256
import json
import unittest

from training.src.data.m3_inputs import TRAIN
from training.src.data.train_blind import intake, render


class ReviewTests(unittest.TestCase):
    def test_isolation_and_intake(self):
        rows = [dict(live_id=l,segment_idx=i,text='</script>pilot-blind',before='',after='')
                for l in TRAIN for i in range(10)]
        sample = sha256(json.dumps(rows,sort_keys=True).encode()).hexdigest()
        data = dict(rows=rows,snapshot='test',sample=sample)
        page = render(data)
        self.assertEqual(page.count('</script>'),1)
        self.assertIn("a.download='train-blind-r1-'",page)
        self.assertIn("key='train-blind-r1:'",page)
        self.assertEqual(json.JSONDecoder().raw_decode(page.split('const P=',1)[1])[0],data)
        doc = dict(sample=sample,snapshot='test',review_mode='blind',training_eligible=False,
                   decisions=[dict(live_id=r['live_id'],segment_idx=r['segment_idx'],decision='uncertain') for r in rows])
        result = intake(json.dumps(doc).encode(),data)
        self.assertFalse(result['training_eligible'])
        self.assertEqual(result['counts'],{'uncertain':50})
        doc['sample']='other'
        with self.assertRaises(ValueError):
            intake(json.dumps(doc).encode(),data)
