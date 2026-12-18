import unittest
from training.src.data.m9_experiment import tag, TRAIN


class TagTests(unittest.TestCase):
    def test_metadata_and_isolation(self):
        import numpy as np
        keys = {(l,j) for l in TRAIN for j in range(10)}
        rows = {l:[[dict(segment_idx=j,label=t) for j,t in enumerate([0]*10+[1,-1])]] for l in TRAIN}
        gold = {l:(np.ones((11,3,2)),np.array([0]*10+[1])) for l in TRAIN}
        blind = {l:(np.ones((1,3,2)),[(l,11)]) for l in TRAIN}
        train,q = tag(rows,gold,blind,keys)
        for i,l in enumerate(TRAIN):
            self.assertEqual(train[l][0][:,1,-1].tolist(),[1]*10+[0])
            self.assertTrue((train[l][0][:,0,-1]==i).all())
            self.assertTrue((q[l][0][:,:,-1]==0).all())
            np.testing.assert_array_equal(train[l][0][:,:,:-1],gold[l][0])
        with self.assertRaises(ValueError):
            tag(rows,gold,blind,keys|{(TRAIN[0],11)})
