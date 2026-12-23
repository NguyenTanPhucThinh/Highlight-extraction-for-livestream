"""Full-window comparison safety and provenance checks without ASR dependencies."""
import tempfile
from pathlib import Path
import unittest
import wave

from training.src.data.align_live import digest
from training.src.data.align_v4 import compare_window, verify_window


class V4Tests(unittest.TestCase):
    def test_actual_window_hash_and_duration_required(self):
        with tempfile.TemporaryDirectory() as temp:
            audio = Path(temp)/'test.wav'
            with wave.open(str(audio), 'wb') as wav:
                wav.setnchannels(1)
                wav.setsampwidth(2)
                wav.setframerate(16000)
                wav.writeframes(b'\0' * 32000)
            evidence = {'audio_sha256': digest(audio), 'start': 10, 'end': 11}
            verify_window(audio, evidence, 10, 11)
            with self.assertRaises(ValueError):
                verify_window(audio, evidence, 10, 12)
            evidence['audio_sha256'] = 'wrong'
            with self.assertRaises(ValueError):
                verify_window(audio, evidence, 10, 11)

    def test_two_actual_speech_outputs_score_independently(self):
        rows = [{'start': 1, 'end': 2, 'text': 'đường trắng ngon'},
                {'start': 2, 'end': 2, 'text': 'invalid reference'}]
        samples = {'start': 0, 'end': 5,
                   'segments': [{'start': 1, 'end': 2, 'text': 'đường trắng ngon',
                                 'avg_logprob': -.2, 'no_speech_prob': .1, 'compression_ratio': 1}],
                   'words': [{'word': 'đường', 'start': 1, 'end': 1.2, 'probability': .99}]}
        pts = {**samples, 'segments': [{**samples['segments'][0], 'text': 'khác biệt'}], 'words': []}
        result = compare_window(rows, samples, pts)
        self.assertEqual(result['decoded_samples']['f1'], 1)
        self.assertEqual(result['source_pts']['f1'], 0)
        self.assertEqual(len(result['reference_anchors']), 1)
        self.assertFalse(result['canonical_clock_verified'])
        self.assertTrue(result['diagnostic_only'])
        self.assertEqual(samples['segments'][0]['text'], 'đường trắng ngon')

    def test_narrower_counterpart_rejected(self):
        with self.assertRaises(ValueError):
            compare_window([], {'start': 190, 'end': 235}, {'start': 200, 'end': 220})


if __name__ == '__main__':
    unittest.main()
