"""Read-only diagnostic: compare the decoded audio sample clock to stream PTS."""

import argparse
import json
import subprocess
from pathlib import Path


def audit(media: Path, ffprobe: str, anchors: list[float]) -> dict:
    result = subprocess.run(
        [ffprobe, '-v', 'error', '-select_streams', 'a:0', '-show_frames',
         '-show_entries', 'stream=sample_rate:frame=best_effort_timestamp_time,nb_samples',
         '-of', 'json', str(media)], capture_output=True, check=True,
    )
    data = json.loads(result.stdout)
    rate = int(data['streams'][0]['sample_rate'])
    samples = 0
    previous_end = None
    steps = []
    mappings = {}
    remaining = sorted(anchors, reverse=True)
    for frame in data['frames']:
        pts = float(frame['best_effort_timestamp_time'])
        count = int(frame['nb_samples'])
        if previous_end is not None and abs(pts - previous_end) > 0.01:
            steps.append((round(samples / rate, 4), round(pts - previous_end, 4)))
        while remaining and remaining[-1] < (samples + count) / rate:
            second = remaining.pop()
            mappings[second] = round(pts + second - samples / rate, 4)
        previous_end = pts + count / rate
        samples += count
    return {'live': media.parent.name, 'decoded_sec': round(samples / rate, 4),
            'last_pts_end': round(previous_end, 4), 'steps_over_10ms': len(steps),
            'decoded_to_pts_hypothesis': mappings, 'out_of_range': remaining}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ffprobe', default='ffprobe')
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args()
    for video in sorted((args.data_dir / 'Data_raw').glob('live_*/*.mp4')):
        source = args.data_dir / 'Data_processed' / 'transcripts' / (video.parent.name + '.jsonl')
        rows = [json.loads(line) for line in source.read_bytes().splitlines()]
        points = {r['start'] for r in rows if r['end'] <= r['start']}
        points.add(rows[-1]['end'])
        print(json.dumps(audit(video, args.ffprobe, sorted(points))))
