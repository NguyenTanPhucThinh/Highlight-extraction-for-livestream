import unittest

from training.src.data.m10 import cascade


class CascadeTests(unittest.TestCase):
    def test_gating_scores_and_predictions(self):
        result = cascade(
            [0, 1, 0, 1, 1],
            [0.49, 0.5, 0.8, 1.0, 0.0],
            [0.99, 0.7, 0.69, 1.0, 1.0],
            0.5,
            0.7,
        )
        self.assertIsInstance(result, list)
        self.assertEqual(result, [
            (0, 0.0, 0),
            (1, 0.7, 1),
            (0, 0.69, 0),
            (1, 1.0, 1),
            (1, 0.0, 0),
        ])
        for row in result:
            self.assertIsInstance(row, tuple)
            self.assertIs(type(row[2]), int)

    def test_unit_thresholds_are_inclusive(self):
        self.assertEqual(
            cascade([0, 1, 1], [1.0, 0.999, 1.0], [1.0, 1.0, 0.999], 1.0, 1.0),
            [(0, 1.0, 1), (1, 0.0, 0), (1, 0.999, 0)],
        )

    def test_zero_scores_are_valid(self):
        self.assertEqual(
            cascade([0, 1], [0.0, 1.0], [0.0, 0.0], 0.5, 0.5),
            [(0, 0.0, 0), (1, 0.0, 0)],
        )

    def test_mismatched_lengths_are_rejected(self):
        for y, first, second in (
            ([0], [], [0.5]),
            ([0], [0.5], []),
            ([], [0.5], [0.5]),
            ([0, 1], [0.5], [0.5]),
            ([0], [0.5, 0.5], [0.5]),
            ([0], [0.5], [0.5, 0.5]),
        ):
            with self.subTest(y=y, first=first, second=second):
                with self.assertRaises(ValueError):
                    cascade(y, first, second, 0.5, 0.5)

    def test_invalid_scores_are_rejected_even_when_gated_out(self):
        for bad in (-0.01, 1.01, float('nan'), float('inf'), -float('inf')):
            for stage in ('first', 'second'):
                with self.subTest(bad=bad, stage=stage):
                    first = [bad] if stage == 'first' else [0.0]
                    second = [bad] if stage == 'second' else [0.5]
                    with self.assertRaises(ValueError):
                        cascade([0], first, second, 0.5, 0.5)

    def test_nonbinary_truth_is_rejected(self):
        for bad in (-1, 2, 0.5, float('nan'), float('inf'), -float('inf')):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    cascade([bad], [0.5], [0.5], 0.5, 0.5)

    def test_invalid_thresholds_are_rejected(self):
        for bad in (0.0, -0.01, 1.01, float('nan'), float('inf'), -float('inf')):
            for stage in ('first', 'second'):
                with self.subTest(bad=bad, stage=stage):
                    cut1, cut2 = (bad, 0.5) if stage == 'first' else (0.5, bad)
                    with self.assertRaises(ValueError):
                        cascade([0], [0.5], [0.5], cut1, cut2)


if __name__ == '__main__':
    unittest.main()
