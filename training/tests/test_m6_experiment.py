import unittest
from training.src.data import m6_experiment as m


class M6Tests(unittest.TestCase):
    def test_pilot_mask_and_run_boundary(self):
        import numpy as np
        class Encoder:
            def encode(self,texts):
                return np.array([[int(t)] for t in texts])
        ids = {(l,i) for l in m.TRAIN for i in range(1,11)}
        data = {}
        for live in m.TRAIN:
            rows = [dict(live_id=live,segment_idx=i,label=y,text_raw=str(i+1))
                    for i,y in enumerate([1]+[-1]*10+[0,-2])]
            data[live] = [rows[:11],rows[11:]]
        g,b = m.prepare(data,ids,Encoder())
        for live in m.TRAIN:
            self.assertEqual(g[live][0][:,:,0].tolist(),[[0,1,0],[0,12,13]])
            self.assertEqual(b[live][0][-1,:,0].tolist(),[10,11,0])
        data[m.TRAIN[0]][0][1]['label']=1
        with self.assertRaises(ValueError):
            m.prepare(data,ids,Encoder())

    def test_nested_disjoint_and_pilot_never_fit(self):
        import numpy as np
        gold,blind,labels = {},{},{}
        for i,l in enumerate(m.TRAIN):
            gold[l] = np.array([[i,0],[i,1]]),np.array([0,1])
            blind[l] = np.array([[i,2],[i,3]]),[(l,2),(l,3)]
            labels.update({(l,2):0,(l,3):1})
        calls=[]
        def predict(x,y,z):
            self.assertFalse(set(x[:,0]) & set(z[:,0]))
            self.assertTrue(max(x[:,1]) < 2)
            calls.append(set(x[:,0]))
            return {name:[.6 if i%2 else .4 for i in z[:,1]] for name in m.NAMES}
        r=m.grouped(gold,blind,labels,predict)
        self.assertEqual(len(calls),25)
        for i in range(5):
            for j,call in enumerate(calls[i*5:i*5+5]):
                self.assertNotIn(i,call)
                self.assertEqual(len(call),4 if j==4 else 3)
        self.assertEqual(r['models']['M6.4']['pilot']['nested']['f1'],1.)
        self.assertEqual(m.threshold([[(0,.4),(1,.6)]]),.5)
        traced = m.grouped(gold,blind,labels,predict,trace=True)
        for live,fold in traced['folds'].items():
            audit = fold.pop('audit')
            self.assertEqual(set(audit['inner']),set(m.TRAIN)-{live})
            self.assertEqual(audit['assisted']+audit['pilot'],[0,1,0,1])
            self.assertEqual(audit['outer']['M6.4'],[.4,.6,.4,.6])
        self.assertEqual(r,traced)
