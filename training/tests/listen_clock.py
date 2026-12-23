"""Make private, paired listening samples for checking the two clock hypotheses."""

import argparse
import json
import subprocess
import wave
from pathlib import Path

RATE = 16000
# Deliberately include surrounding speech; these are not corrected annotations.
WINDOWS = [(16, 82, 200, 220), (97, 97, 348, 397), (166, 176, 1112, 1130), (201, 201, 1380, 1418)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ffmpeg', default='ffmpeg')
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args()
    video, = (args.data_dir / 'Data_raw/live_001').glob('*.mp4')
    transcript = args.data_dir / 'Data_processed/transcripts/live_001.jsonl'
    rows = list(map(json.loads, transcript.read_bytes().splitlines()))
    out = args.data_dir / 'Data_clock_review/live_001'
    out.mkdir(parents=True, exist_ok=False)
    for clock in ('samples', 'pts'):
        # Decode from the start, avoiding seek/keyframe offsets and packet count assumptions.
        for first, last, start, end in WINDOWS:
            if clock == 'samples':
                filters = f'aresample={RATE},atrim=start_sample={start * RATE}:end_sample={end * RATE}'
            else:
                filters = f'atrim=start={start}:end={end},aresample={RATE}'
            dest = out / f'{first:03}_{last:03}_{clock}.wav'
            subprocess.run([args.ffmpeg, '-nostdin', '-v', 'error', '-xerror', '-n', '-i', str(video),
                            '-map', '0:a:0', '-ac', '1', '-af', filters + ',asetpts=N/SR/TB',
                            '-c:a', 'pcm_s16le', str(dest)], check=True)
            with wave.open(str(dest), 'rb') as wav:
                duration = wav.getnframes() / wav.getframerate()
                if abs(duration - (end - start)) > 0.05:
                    raise ValueError(f'{dest}: discontinuity in listening window: {duration}')
            print(dest.name, duration, 'seconds')
    with (out / 'context.txt').open('x', encoding='utf-8') as f:
        print('Chỉ đối chiếu lời nói, không dùng làm nhãn hoặc biên clip.', file=f)
        print('samples: nối các mẫu audio. pts: thời gian phát media.', file=f)
        for first, last, start, end in WINDOWS:
            print(f'\n{first:03}_{last:03} ({start}-{end}s)', file=f)
            for i in range(first - 2, last + 3):
                print(i, rows[i]['text'], file=f)


if __name__ == '__main__':
    main()
