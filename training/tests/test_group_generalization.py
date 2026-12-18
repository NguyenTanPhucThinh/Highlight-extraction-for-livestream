import unittest
from unittest.mock import patch
from training.src.data import group_generalization as g


class GroupTests(unittest.TestCase):
    def test_nested_boundaries(self):
        calls = []
        def predict(fit, held):
            calls.append((set(fit),held))
            return [(1,.5),(0,.4)]
        self.assertEqual(set(g.TRAIN), {'live_001','live_002','live_005','live_006','live_007'})
        for outer, fit, threshold, _ in g.folds(predict):
            self.assertEqual(len(calls), 5)
            self.assertEqual(calls.pop(), (set(g.TRAIN)-{outer},outer))
            self.assertEqual({v for _,v in calls}, set(fit))
            for inside, v in calls:
                self.assertEqual(inside, set(g.TRAIN)-{outer,v})
            self.assertEqual(threshold,.45)
            calls.clear()

    def test_fixed_training_does_not_select_on_held_live(self):
        import torch
        from training.src.data import m4_training as m
        x = torch.arange(12,dtype=torch.float32).reshape(4,3)
        y = torch.tensor([0,1,1,0])
        with patch.object(m,'_evaluate',wraps=m._evaluate) as evaluate:
            results = [m.train([(x,y)],[(x,label)],balanced=True,epochs=4,fixed_epochs=True)
                       for label in (y,1-y)]
            self.assertEqual(evaluate.call_count,2)
        self.assertEqual(results[0][1],results[1][1])
        self.assertEqual(len(results[0][2]),4)
        self.assertTrue(all(h['val_loss'] is None for h in results[0][2][:-1]))
