from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from training.src.data import train_round as r


def fixture_groups():
    return {live: [[dict(live_id=live, segment_idx=i, label=-1,
                         text_raw=f'{live}:{i}') for i in range(40)],
                   [dict(live_id=live, segment_idx=100+i, label=label,
                         text_raw=f'{live}:{100+i}')
                    for i, label in enumerate((-1, 0, 1, -2, -1))]]
            for live in r.TRAIN}


class TrainRoundTests(unittest.TestCase):
    def packet(self, groups, pilot):
        root = Path('synthetic-unused')
        with patch.object(r, 'load', return_value=groups) as load, patch.object(
                r.silver_blind, 'packet', return_value=dict(rows=pilot)) as blind:
            result = r.packet(root)
        load.assert_called_once_with(root)
        blind.assert_called_once_with(root)
        return result

    def test_schema_order_digest_and_no_leakage(self):
        groups = fixture_groups()
        # Include held-out data to ensure the training allowlist is honored.
        groups['live_003'] = deepcopy(groups[r.TRAIN[0]])
        groups['live_004'] = deepcopy(groups[r.TRAIN[0]])
        pilot = [dict(live_id=live, segment_idx=i)
                 for live in r.TRAIN for i in (0, 10, 39)]
        original = deepcopy(groups)
        result = self.packet(groups, pilot)
        self.assertEqual(groups, original)
        self.assertEqual(set(result), {'rows', 'snapshot', 'sample'})
        self.assertEqual(result['snapshot'], r.SNAPSHOT)
        self.assertEqual(result['sample'], sha256(
            json.dumps(result['rows'], sort_keys=True).encode()).hexdigest())
        expected = []
        for live in r.TRAIN:
            eligible = [i for i in range(40) if i not in (0, 1, 9, 10, 11, 38, 39)]
            eligible += [100, 104]
            ordered = sorted(eligible, key=lambda i: (
                sha256(f'365:{live}:{i}'.encode()).hexdigest(), i))[:10]
            expected.extend((live, i) for i in ordered)
        self.assertEqual([(row['live_id'], row['segment_idx'])
                          for row in result['rows']], expected)
        self.assertEqual(len(set(expected)), 10 * len(r.TRAIN))
        forbidden = {f"{row['live_id']}:{row['segment_idx']}" for row in pilot}
        for row in result['rows']:
            self.assertEqual(set(row), {'live_id', 'segment_idx', 'text', 'before', 'after'})
            self.assertFalse(forbidden.intersection(row[k] for k in ('text', 'before', 'after')))
        reordered = {live: list(reversed(blocks)) for live, blocks in groups.items()}
        self.assertEqual(self.packet(reordered, list(reversed(pilot))), result)

    def test_context_is_same_run_and_may_be_labeled(self):
        groups = {}
        for live in r.TRAIN:
            # Exactly ten eligible currents, each in a distinct run.
            groups[live] = [[dict(live_id=live, segment_idx=3*i+j, label=label,
                                  text_raw=f'{live}:{3*i+j}')
                             for j, label in enumerate((-1, 0, -2))]
                            for i in range(10)]
        result = self.packet(groups, [])
        for row in result['rows']:
            self.assertEqual(row['before'], '')
            self.assertEqual(row['after'], f"{row['live_id']}:{row['segment_idx']+1}")
        # Last-in-run currents have no after, even when the next run exists.
        for blocks in groups.values():
            for block in blocks:
                block[0]['label'] = 1
                block[-1]['label'] = -1
        for row in self.packet(groups, [])['rows']:
            self.assertEqual(row['after'], '')
            self.assertEqual(row['before'], f"{row['live_id']}:{row['segment_idx']-1}")

    def test_pilot_keys_are_scoped_by_live(self):
        groups = fixture_groups()
        pilot = [dict(live_id='live_003', segment_idx=i) for i in range(105)]
        self.assertEqual(self.packet(groups, pilot), self.packet(groups, []))

    def test_insufficient_after_context_exclusion_fails(self):
        groups = fixture_groups()
        pilot = [dict(live_id=r.TRAIN[0], segment_idx=i) for i in range(40)]
        with self.assertRaisesRegex(ValueError, 'Need ten'):
            self.packet(groups, pilot)

    def test_duplicate_keys_fail(self):
        groups = fixture_groups()
        groups[r.TRAIN[0]].append([deepcopy(groups[r.TRAIN[0]][0][0])])
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            self.packet(groups, [])

    def test_hash_ties_use_index(self):
        class Digest:
            def hexdigest(self):
                return 'constant'
        with patch.object(r, 'sha256', return_value=Digest()):
            result = self.packet(fixture_groups(), [])
        for live in r.TRAIN:
            self.assertEqual([row['segment_idx'] for row in result['rows']
                              if row['live_id'] == live], list(range(10)))


if __name__ == '__main__':
    unittest.main()
