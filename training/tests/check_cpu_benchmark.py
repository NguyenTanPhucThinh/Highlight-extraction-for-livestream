"""Check local aggregate CPU benchmark reports without importing GPU dependencies."""
import json
import math
from pathlib import Path

from training.src.data.cpu_candidates import CANDIDATES, expected
from training.src.data.m3_inputs import INPUT_SHA256, VALIDATION_SHA256


def require(ok, description):
    if not ok:
        raise ValueError(description)


def check(root, report, *, candidates=CANDIDATES):
    require(report['scope'] == 'assisted_validation_cpu_only' and report['independent_evaluation'] is False
            and report['train_hash'] == INPUT_SHA256 and report['validation_hash'] == VALIDATION_SHA256
            and report['threads'] == 2 and candidates and set(candidates) <= set(CANDIDATES)
            and set(report['models']) == set(candidates), 'Wrong scope or candidates')
    for name in candidates:
        model = report['models'][name]
        p = model['parity']
        require(p['count'] == 211 and p['flips'] == 0 and 0 <= p['max_absolute_error'] <= 1e-4
                and p['threshold'] == expected(root, name)['tuned']['threshold'], name + ' parity')
        memory = model['memory']
        require(memory['peak_rss_bytes'] >= max(memory['rss_baseline_bytes'], memory['rss_after_load_bytes'])
                and min(memory.values()) > 0, name + ' RSS')
        require(model['repeats'] == 20 and model['warmup_calls_per_request'] == 1 and model['artifact_bytes'] > 0
                and 0 < model['load_seconds'] < math.inf and set(model['requests']) == {'16', '64'}, name + ' protocol')
        for size, request in model['requests'].items():
            require(request['segments_per_request'] == int(size)
                    and 0 < request['latency_p50_seconds'] <= request['latency_p95_seconds'] < math.inf
                    and 0 < request['throughput_segments_per_second'] < math.inf, name + ' timings')


def merge(root):
    directory = root / 'Data_reports'
    report = None
    for name in CANDIDATES:
        part = json.loads((directory / f'cpu-{name}-v1.json').read_text(encoding='utf-8-sig'))
        models = part.pop('models')
        require(set(models) == {name}, 'Unexpected candidate in partial report')
        if report is None:
            report = dict(part, models={})
        require(part == {k: v for k, v in report.items() if k != 'models'}, 'Inconsistent benchmark metadata')
        report['models'].update(models)
    check(root, report)
    with (directory / 'cpu-benchmark-v1.json').open('x', encoding='utf8') as output:
        json.dump(report, output, indent=2, allow_nan=False)
    return report


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--merge', action='store_true', help='Validate and combine four per-candidate reports')
    mode.add_argument('--candidate', choices=CANDIDATES, help='Validate only one partial report')
    args = parser.parse_args()
    root = Path('data')
    if args.merge:
        report = merge(root)
    else:
        filename = f'cpu-{args.candidate}-v1.json' if args.candidate else 'cpu-benchmark-v1.json'
        report = json.loads((root / 'Data_reports' / filename).read_text(encoding='utf-8-sig'))
    check(root, report, candidates=(args.candidate,) if args.candidate else CANDIDATES)
    count = len(report['models'])
    print(f'PASS: {count}/{len(CANDIDATES)} candidates, {211*count} probabilities, zero flips, {40*count} timed requests')
    for name, model in report['models'].items():
        print(name, 'load s / artifact MiB / peak MiB / max error:', round(model['load_seconds'], 3),
              round(model['artifact_bytes']/2**20, 2), round(model['memory']['peak_rss_bytes']/2**20, 2),
              model['parity']['max_absolute_error'])
        for size, request in model['requests'].items():
            print(size, 'p50/p95 ms, segments/s:', round(request['latency_p50_seconds']*1000, 1),
                  round(request['latency_p95_seconds']*1000, 1), round(request['throughput_segments_per_second'], 2))
