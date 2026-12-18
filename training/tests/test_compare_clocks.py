"""Synthetic tests for diagnostic clock comparison; no ASR download."""
import unittest

from training.src.data.compare_clocks import (
    distinctive_vocabulary, lexical_scores, reference_anchors, score_output,
)


class ClockComparisonTests(unittest.TestCase):
    def test_overlap_counts_repetitions_not_just_sets(self):
        score = lexical_scores('một hai ba', 'một một một')
        self.assertAlmostEqual(score['precision'], 1/3)
        self.assertAlmostEqual(score['recall'], 1/3)
        self.assertEqual(score['bigram_recall'], 0)

    def test_empty_and_exact_scores(self):
        self.assertEqual(lexical_scores('', '')['f1'], 0)
        self.assertEqual(lexical_scores('đặc biệt', 'ĐẶC BIỆT!')['f1'], 1)
        self.assertLess(lexical_scores('đặc biệt', 'dac biet')['f1'], 1)

    def test_invalid_rows_excluded_from_reference(self):
        rows = [{'start': 0, 'end': 1, 'text': 'valid anchor'},
                {'start': 1, 'end': 1, 'text': 'invalid'},
                {'start': 2, 'end': 3, 'text': 'second anchor'}]
        anchors = reference_anchors(rows, 1, 1, 0, 3)
        self.assertEqual([r['segment_idx'] for r in anchors], [0, 2])
        self.assertNotIn('segment_idx', rows[0])

    def test_distinctive_words_require_confidence_and_no_risk(self):
        anchors = [{'segment_idx': 0, 'text': 'đường trắng'}]
        segments = [{'text': 'đường trắng', 'avg_logprob': -.2, 'no_speech_prob': .1,
                     'compression_ratio': 1, 'words': [{'word': 'đường', 'probability': .99},
                                                        {'word': 'trắng', 'probability': .3}]}]
        result = score_output(anchors, segments, {'đường', 'trắng'})
        self.assertEqual(result['confident_distinctive_matches'], ['đường'])
        segments[0]['compression_ratio'] = 5
        self.assertEqual(score_output(anchors, segments, {'đường'})['confident_distinctive_matches'], [])

    def test_per_anchor_scoring_retains_identity_and_has_no_clock_authority(self):
        anchors = [{'segment_idx': 7, 'text': 'đường trắng'},
                   {'segment_idx': 9, 'text': 'khác biệt'}]
        segments = [{'text': 'đường trắng', 'avg_logprob': -.2, 'no_speech_prob': .1,
                     'compression_ratio': 1, 'words': []}]
        result = score_output(anchors, segments, set())
        self.assertEqual([r['segment_idx'] for r in result['per_anchor']], [7, 9])
        self.assertIsNone(result['distinctive_recall'])
        self.assertNotIn('canonical_clock_verified', result)
        self.assertEqual(anchors[0]['text'], 'đường trắng')

    def test_common_tokens_not_distinctive(self):
        rows = [{'text': 'chung riêng'}] * 4 + [{'text': 'đường'}]
        vocab = distinctive_vocabulary(rows)
        self.assertNotIn('chung', vocab)
        self.assertIn('đường', vocab)


if __name__ == '__main__':
    unittest.main()
