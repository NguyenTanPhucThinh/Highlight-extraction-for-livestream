"""Synthetic alignment safety tests; no model or audio download needed."""
import tempfile
import unittest
from pathlib import Path

from training.src.data.align_live import build_candidate, immutable, matches, packet_timeline, to_pts


def words(text, start, step=.3):
    return [{'word': token, 'start': start + i*step, 'end': start + (i+1)*step,
             'probability': .99} for i, token in enumerate(text.split())]


class AlignmentTests(unittest.TestCase):
    def fixture(self, text='three unique words'):
        rows = [{'start': 0, 'end': 1, 'text': 'before anchor words'},
                {'start': 2, 'end': 2, 'text': text},
                {'start': 4, 'end': 5, 'text': 'after anchor words'}]
        annotation = {'segments': [{'type': 'product', 'start': 0, 'end': 2}]}
        evidence = {'canonical_clock_verified': True, 'windows': [{'window_id': 0, 'start': 0, 'end': 6,
                                'words': words(rows[0]['text'], 0) + words(text, 2)
                                + words(rows[2]['text'], 4)}]}
        return rows, annotation, evidence

    def test_unique_exact_match_two_anchors(self):
        rows, labels, evidence = self.fixture()
        candidate, decisions, anchors = build_candidate(rows, labels, evidence)
        self.assertEqual(decisions[0]['status'], 'recovered_candidate')
        self.assertEqual(candidate[1]['start'], 2)
        self.assertAlmostEqual(candidate[1]['end'], 2.9)
        self.assertEqual([r['text'] for r in candidate], [r['text'] for r in rows])
        self.assertEqual(candidate[0]['start'], rows[0]['start'])
        self.assertEqual(len(anchors[0]['checks']), 2)
        self.assertEqual(rows[1]['end'], 2)

    def test_short_repetition_and_ambiguous_match_quarantined(self):
        for text in ('yes', 'yes yes yes', 'three unique words'):
            rows, labels, evidence = self.fixture(text)
            if text == 'three unique words':
                evidence['windows'][0]['words'] += words(text, 3)
            candidate, decisions, _ = build_candidate(rows, labels, evidence)
            self.assertEqual(decisions[0]['status'], 'unresolved')
            self.assertIsNone(candidate[1]['start'])
            self.assertIsNone(candidate[1]['end'])
            self.assertEqual(candidate[1]['source_start'], 2)

    def test_no_anchors_or_low_confidence_cannot_recover(self):
        for condition in ('anchors', 'confidence'):
            rows, labels, evidence = self.fixture()
            if condition == 'anchors':
                evidence['windows'][0]['words'] = words(rows[1]['text'], 2)
            else:
                evidence['windows'][0]['words'][3]['probability'] = .2
            candidate, decisions, _ = build_candidate(rows, labels, evidence)
            self.assertEqual(decisions[0]['status'], 'unresolved')
            self.assertTrue(candidate[1]['timestamp_quarantined'])

    def test_positive_and_endpoint_protection(self):
        for condition in ('endpoint', 'positive'):
            rows, labels, evidence = self.fixture()
            labels['segments'].append({'type': 'product' if condition == 'endpoint' else 'highlight',
                                       'start': 1, 'end': 1})
            with self.assertRaises(ValueError):
                build_candidate(rows, labels, evidence)

    def test_decoder_hallucination_flags_reject_match(self):
        rows, labels, evidence = self.fixture()
        evidence['windows'][0]['segments'] = [
            {'start': 2, 'end': 3, 'compression_ratio': 4,
             'avg_logprob': -.2, 'no_speech_prob': .1}]
        _, decisions, _ = build_candidate(rows, labels, evidence)
        self.assertEqual(decisions[0]['status'], 'unresolved')

    def test_source_overlap_not_accepted(self):
        rows, labels, evidence = self.fixture()
        rows.append({'start': 2, 'end': 3, 'text': 'different text'})
        candidate, decisions, _ = build_candidate(rows, labels, evidence)
        self.assertEqual(decisions[0]['status'], 'unresolved')

    def test_discontinuous_packet_clock_and_no_canonical_shift(self):
        mapping = packet_timeline([{'pts_time': '0', 'duration_time': '3'},
                                   {'pts_time': '63', 'duration_time': '3'}])
        self.assertEqual(to_pts(4, mapping), 64)
        aac = packet_timeline([{'pts_time': '0', 'duration_time': '60'},
                               {'pts_time': '60', 'duration_time': '.021333'}],
                              decoded_packet_duration=1024/48000)
        self.assertAlmostEqual(to_pts(1024/48000, aac), 60)
        rows, labels, evidence = self.fixture()
        evidence['canonical_clock_verified'] = False
        evidence['packet_timeline'] = mapping
        candidate, decisions, anchors = build_candidate(rows, labels, evidence)
        self.assertIsNone(candidate[1]['start'])
        self.assertEqual(decisions[0]['reason'], 'audio_match_but_canonical_clock_unverified')
        self.assertTrue(anchors[0]['checks'][1]['decoded_consistent'])
        self.assertFalse(anchors[0]['checks'][1]['pts_consistent'])

    def test_immutable_preserves_edits(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'candidate.json'
            immutable(path, b'original')
            immutable(path, b'original')
            path.write_bytes(b'human work')
            with self.assertRaises(ValueError):
                immutable(path, b'new')
            self.assertEqual(path.read_bytes(), b'human work')

    def test_exact_matching_keeps_vietnamese_accents(self):
        self.assertTrue(matches('một hai ba', words('một hai ba', 1)))
        self.assertFalse(matches('mot hai ba', words('một hai ba', 1)))
        self.assertFalse(matches('một hai ba', words('một hai ba', 1, step=0)))


if __name__ == '__main__':
    unittest.main()
