import unittest
from training.src.data.pilot_gold import split, TRAIN


class GoldSplitTests(unittest.TestCase):
    def test_exclusion(self):
        data = {l:[[dict(live_id=l,segment_idx=i,label=y,text_raw=l+str(i))
                    for i,y in enumerate([-1]*10+[-2,0,1])]] for l in TRAIN}
        keys = {(l,i) for l in TRAIN for i in range(10)}
        for held in TRAIN:
            fit,query = split(data,keys,held)
            self.assertEqual(fit,[(l+str(i),i-11) for l in TRAIN if l!=held for i in (11,12)])
            self.assertEqual({k for k,_ in query},{(held,i) for i in range(10)})
        data[TRAIN[0]][0][0]['label']=1
        with self.assertRaises(ValueError):
            split(data,keys,TRAIN[1])
