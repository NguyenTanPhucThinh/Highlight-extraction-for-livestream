"""Clock auditing uses decoded frame sizes, not a fixed AAC packet length."""

import json
import unittest
from pathlib import Path
from unittest.mock import patch

from training.tests.audit_clock import audit


class ClockTests(unittest.TestCase):
    @patch('training.tests.audit_clock.subprocess.run')
    def test_gap_boundary_and_partial_frame(self, run):
        run.return_value.stdout = json.dumps({
            'streams': [{'sample_rate': '8000'}],
            'frames': [
                {'nb_samples': 8000, 'best_effort_timestamp_time': '0'},
                {'nb_samples': 4000, 'best_effort_timestamp_time': '4'},
                {'nb_samples': 2000, 'best_effort_timestamp_time': '4.5'},
            ],
        })
        result = audit(Path('live_test/source.mp4'), 'ffprobe', [1.75, 1.25, 0.5, 1])
        self.assertEqual(result['decoded_to_pts_hypothesis'], {0.5: 0.5, 1: 4, 1.25: 4.25})
        self.assertEqual(result['steps_over_10ms'], 1)
        self.assertEqual(result['decoded_sec'], 1.75)
        self.assertEqual(result['last_pts_end'], 4.75)
        self.assertEqual(result['out_of_range'], [1.75])
