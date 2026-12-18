"""Synthetic CPU benchmark tests; no datasets, models, or network required."""
import json
import math
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from training.src.data import cpu_measure


class CPUMeasureTests(unittest.TestCase):
    def test_real_process_synthetic_measurements(self):
        requests = {
            'small': [f'synthetic private text {i}' for i in range(16)],
            'large': [f'synthetic private text {i}' for i in range(64)],
        }
        calls = []

        def predict(texts):
            calls.append(list(texts))
            return [float(i % 2) for i in range(len(texts))]

        loader = Mock(return_value=predict)
        result = cpu_measure.measure(loader, requests, repeats=3)
        loader.assert_called_once_with()
        self.assertEqual(calls, [requests['small']] * 4 + [requests['large']] * 4)
        self.assertEqual(result['schema_version'], 1)
        self.assertEqual(result['repeats'], 3)
        self.assertEqual(result['warmup_calls_per_request'], 1)
        self.assertGreaterEqual(result['load_seconds'], 0)
        memory = result['memory']
        self.assertGreater(memory['rss_baseline_bytes'], 0)
        self.assertGreater(memory['rss_after_load_bytes'], 0)
        self.assertGreaterEqual(memory['peak_rss_bytes'], memory['rss_baseline_bytes'])
        self.assertGreaterEqual(memory['peak_rss_bytes'], memory['rss_after_load_bytes'])
        for name, texts in requests.items():
            metrics = result['requests'][name]
            self.assertEqual(metrics['segments_per_request'], len(texts))
            for key in ('latency_p50_seconds', 'latency_p95_seconds',
                        'throughput_segments_per_second'):
                self.assertTrue(math.isfinite(metrics[key]))
                self.assertGreater(metrics[key], 0)
            self.assertLessEqual(metrics['latency_p50_seconds'], metrics['latency_p95_seconds'])
        self.assertNotIn('synthetic private text', json.dumps(result))
        self.assertNotIn('scores', json.dumps(result))

    def test_exact_timing_nearest_rank_throughput_and_windows_peak(self):
        memory = SimpleNamespace(rss=100, peak_wset=500)
        # Loading takes two seconds; prediction latencies are 4, 1, 3, 2.
        clock = [0, 2, 10, 14, 20, 21, 30, 33, 40, 42]
        with patch.object(cpu_measure.psutil, 'Process') as process, \
                patch.object(cpu_measure.threading, 'Thread') as thread, \
                patch.object(cpu_measure.time, 'perf_counter', side_effect=clock):
            process.return_value.memory_info.return_value = memory
            result = cpu_measure.measure(lambda: lambda texts: [0] * len(texts),
                                         {'batch': ['x'] * 16}, repeats=4)
        self.assertEqual(result['load_seconds'], 2)
        self.assertEqual(result['memory'], {
            'rss_baseline_bytes': 100, 'rss_after_load_bytes': 100,
            'peak_rss_bytes': 500,
        })
        self.assertEqual(result['requests']['batch'], {
            'segments_per_request': 16,
            'latency_p50_seconds': 2,
            'latency_p95_seconds': 4,
            'throughput_segments_per_second': 6.4,
        })
        thread.return_value.start.assert_called_once_with()
        thread.return_value.join.assert_called_once_with()

    def test_predictor_mutation_does_not_change_original_or_later_batches(self):
        original = [str(i) for i in range(16)]
        seen = []

        def predict(texts):
            seen.append(list(texts))
            texts.clear()
            return [0.5] * 16

        cpu_measure.measure(lambda: predict, {'batch': original}, repeats=2)
        self.assertEqual(original, [str(i) for i in range(16)])
        self.assertEqual(seen, [original] * 3)

    def test_invalid_configuration_rejected_before_loading(self):
        loader = Mock()
        cases = [({}, 1), ([], 1), ({'': ['x'] * 16}, 1),
                 ({1: ['x'] * 16}, 1), ({'x': ['x'] * 15}, 1),
                 ({'x': ['x'] * 65}, 1), ({'x': ('x',) * 16}, 1),
                 ({'x': [None] * 16}, 1)]
        cases += [({'x': ['x'] * 16}, value) for value in (0, -1, True, 1.5, '2')]
        for requests, repeats in cases:
            with self.subTest(requests=requests, repeats=repeats):
                with self.assertRaises(ValueError):
                    cpu_measure.measure(loader, requests, repeats)
        loader.assert_not_called()
        with self.assertRaises(ValueError):
            cpu_measure.measure(None, {'x': ['x'] * 16})

    def test_invalid_loader_result(self):
        with self.assertRaisesRegex(ValueError, 'callable predictor'):
            cpu_measure.measure(lambda: None, {'x': ['x'] * 16})

    def test_invalid_prediction_outputs(self):
        outputs = [None, (0,) * 16, [0] * 15, [0] * 17,
                   [True] * 16, ['0'] * 16, [complex(1)] * 16,
                   [float('nan')] * 16, [float('inf')] * 16,
                   [float('-inf')] * 16]
        for output in outputs:
            for invalid_on_repeat in (False, True):
                with self.subTest(output=output, invalid_on_repeat=invalid_on_repeat):
                    predict = Mock(side_effect=[[0] * 16, output]) if invalid_on_repeat else Mock(return_value=output)
                    with self.assertRaises(ValueError):
                        cpu_measure.measure(lambda: predict, {'x': ['x'] * 16}, repeats=1)

    def test_nonreproducible_predictions_rejected(self):
        predict = Mock(side_effect=[[0] * 16, [1] * 16])
        with self.assertRaisesRegex(ValueError, 'not reproducible'):
            cpu_measure.measure(lambda: predict, {'x': ['x'] * 16}, repeats=1)

    def test_invalid_elapsed_time_rejected(self):
        for elapsed in (0, -1, float('nan'), float('inf')):
            with self.subTest(elapsed=elapsed), \
                    patch.object(cpu_measure.time, 'perf_counter', side_effect=[0, 1, 0, elapsed]):
                with self.assertRaisesRegex(ValueError, 'positive finite seconds'):
                    cpu_measure.measure(lambda: lambda texts: [0] * len(texts),
                                        {'x': ['x'] * 16}, repeats=1)

    def test_predictor_failure_joins_sampler_and_propagates(self):
        with patch.object(cpu_measure.threading, 'Thread') as thread:
            predict = Mock(side_effect=RuntimeError('synthetic failure'))
            with self.assertRaisesRegex(RuntimeError, 'synthetic failure'):
                cpu_measure.measure(lambda: predict, {'x': ['x'] * 16})
        thread.return_value.join.assert_called_once_with()


if __name__ == '__main__':
    unittest.main()
