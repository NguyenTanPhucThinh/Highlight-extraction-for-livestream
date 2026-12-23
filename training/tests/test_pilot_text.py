"""Synthetic, stdlib-only checks for pilot text features."""
import unicodedata
import unittest
from unittest.mock import patch

from training.src.data.pilot_text import features


class PilotTextTests(unittest.TestCase):
    def test_empty_and_punctuation_only(self):
        expected = {'tokens': 0, 'repeat_trigram': 0.0, 'neighbor_jaccard': 0.0}
        for text in ('', ' \t\n', '!? _ -- 😀'):
            with self.subTest(text=text):
                self.assertEqual(features(text), expected)
                self.assertEqual(features(text, '', 'word'), expected)

    def test_word_count_punctuation_digits_and_underscores(self):
        self.assertEqual(features('Xin, CHÀO! giá_123 đồng.')['tokens'], 5)
        self.assertEqual(features("can't")['tokens'], 2)

    def test_unicode_casefold_and_canonical_normalization(self):
        text = 'GIẢM GIÁ SỮA'
        decomposed = unicodedata.normalize('NFD', text.lower())
        result = features(text, decomposed)
        self.assertEqual(result['tokens'], 3)
        self.assertEqual(result['neighbor_jaccard'], 1.0)
        self.assertEqual(features('Straße', 'STRASSE')['neighbor_jaccard'], 1.0)
        self.assertEqual(features('sữa', 'sua')['neighbor_jaccard'], 0.0)

    def test_short_and_unique_trigrams(self):
        for text in ('one', 'one two', 'one two three', 'one two three four'):
            self.assertEqual(features(text)['repeat_trigram'], 0.0)

    def test_repetition_counts_occurrences_beyond_first(self):
        self.assertEqual(features('a a a a a')['repeat_trigram'], 2 / 3)
        # Six windows, three distinct windows; repeated windows overlap.
        self.assertEqual(features('a b c a b c a b')['repeat_trigram'], 0.5)

    def test_jaccard_uses_sets_and_best_neighbor(self):
        result = features('a a b', 'a c', 'a b c')
        self.assertEqual(result['neighbor_jaccard'], 2 / 3)
        self.assertEqual(features('a a b', 'a b c', 'a c'), result)
        self.assertEqual(features('a a b', '', 'a b')['neighbor_jaccard'], 1.0)
        self.assertEqual(features('a', '', 'z')['neighbor_jaccard'], 0.0)

    def test_non_strings_are_rejected(self):
        for args in ((None,), ('text', None), ('text', '', 1)):
            with self.subTest(args=args), self.assertRaises(TypeError):
                features(*args)

    def test_pure_and_deterministic_without_file_reads(self):
        with patch('builtins.open', side_effect=AssertionError('no file reads')):
            first = features('a b c a b c', 'a b', 'c')
            self.assertEqual(first, features('a b c a b c', 'a b', 'c'))


if __name__ == '__main__':
    unittest.main()
