"""Immutable v4: actual full-window PTS ASR versus hash-verified v3 samples.

No recovered times or canonical clock claims. Public model is cached locally.
"""
from __future__ import annotations
import argparse
import importlib.metadata
import json
from pathlib import Path
import subprocess
import wave

from training.src.data.align_live import digest, encode, immutable, WINDOWS
from training.src.data.compare_clocks import score_output, distinctive_vocabulary


def verify_window(audio, evidence, start, end):
    if evidence['audio_sha256'] != digest(audio) or evidence['start'] != start or evidence['end'] != end:
        raise ValueError('Window source/hash mismatch')
    with wave.open(str(audio), 'rb') as wav:
        if wav.getframerate() != 16000 or wav.getnchannels() != 1 or abs(wav.getnframes()/16000 - (end-start)) > .05:
            raise ValueError('Incomplete full-window audio')


def compare_window(rows, samples, pts):
    lo, hi = samples['start'], samples['end']
    if (pts['start'], pts['end']) != (lo, hi):
        raise ValueError('Clock comparison bounds differ')
    anchors = [{'segment_idx': i, **r} for i, r in enumerate(rows)
               if r['start'] < r['end'] and lo <= r['start'] <= hi]
    def convert(evidence):
        return [{**s, 'words': [w for w in evidence['words']
                               if s['start'] <= w['start'] < s['end']]} for s in evidence['segments']]
    rare = distinctive_vocabulary(rows)
    return {'reference_anchors': anchors,
            'decoded_samples': score_output(anchors, convert(samples), rare),
            'source_pts': score_output(anchors, convert(pts), rare),
            'canonical_clock_verified': False, 'diagnostic_only': True}


def run(data_dir='data', ffmpeg='ffmpeg'):
    root = Path(data_dir).resolve()
    old = root/'Data_alignment/live001-audio-v3'
    out = root/'Data_alignment/live001-audio-v4'
    if out.resolve() != out:
        raise ValueError('Redirected v4 output')
    manifest = json.loads((old/'alignment_manifest.json').read_text(encoding='utf-8'))
    original_evidence = json.loads((old/'asr_evidence.json').read_text(encoding='utf-8'))
    if digest(old/'asr_evidence.json') != manifest['evidence_sha256']:
        raise ValueError('Invalid v3 evidence hash')
    if digest(old/'live_001.transcript_candidate.jsonl') != manifest['candidate_sha256']:
        raise ValueError('Invalid v3 candidate hash')
    for path, checksum in manifest['source_hashes'].items():
        if digest(root/path) != checksum:
            raise ValueError('Original source changed')
    rows = [json.loads(line) for line in (root/'Data_processed/transcripts/live_001.jsonl').read_text(encoding='utf-8-sig').splitlines()]
    choices = sorted(p for p in (root/'Data_alignment/models/small/models--Systran--faster-whisper-small/snapshots').glob('*') if (p/'model.bin').is_file())
    if len(choices) != 1:
        raise ValueError('Need exactly one cached small model')
    snapshot = choices[0]
    model_hashes = {p.relative_to(snapshot).as_posix(): digest(p) for p in sorted(snapshot.rglob('*')) if p.is_file()}
    model = None
    reused = {}
    evidence = {**original_evidence, 'windows': []}
    comparisons = []
    for n, (lo, hi) in enumerate(WINDOWS):
        samples = json.loads((old/f'window_{n}_evidence.json').read_text(encoding='utf-8'))
        sample_audio = old/f'audio/window_{n}.wav'
        verify_window(sample_audio, samples, lo, hi)
        immutable(out/f'audio/window_{n}.wav', sample_audio.read_bytes())
        reused[f'audio/window_{n}.wav'] = digest(sample_audio)
        immutable(out/f'v3_window_{n}_evidence.json', (old/f'window_{n}_evidence.json').read_bytes())
        reused[f'v3_window_{n}_evidence.json'] = digest(old/f'window_{n}_evidence.json')
        audio = out/f'audio/window_{n}_pts.wav'
        audio.parent.mkdir(parents=True, exist_ok=True)
        pts_path = out/f'window_{n}_pts_evidence.json'
        if not audio.exists():
            subprocess.run([ffmpeg, '-nostdin', '-v', 'error', '-xerror', '-n', '-i',
                            str(root/'Data_raw/live_001/video.mp4'), '-map', '0:a:0', '-ac', '1',
                            '-af', f'atrim=start={lo}:end={hi},aresample=16000,asetpts=N/SR/TB',
                            '-c:a', 'pcm_s16le', str(audio)], check=True)
        if pts_path.exists():
            pts = json.loads(pts_path.read_text(encoding='utf-8'))
            if pts['model_files'] != model_hashes:
                raise ValueError('Cached PTS evidence model mismatch')
        else:
            if model is None:
                from faster_whisper import WhisperModel
                model = WhisperModel(str(snapshot), device='cpu', compute_type='int8', cpu_threads=4, local_files_only=True)
            segments, info = model.transcribe(str(audio), language='vi', beam_size=5, temperature=0.,
                                              word_timestamps=True, condition_on_previous_text=False, vad_filter=False)
            words, speech = [], []
            for s in segments:
                speech.append({'start': lo+s.start, 'end': lo+s.end, 'text': s.text,
                               'avg_logprob': s.avg_logprob, 'no_speech_prob': s.no_speech_prob,
                               'compression_ratio': s.compression_ratio})
                words.extend({'word': w.word, 'start': lo+w.start, 'end': lo+w.end,
                              'probability': w.probability} for w in s.words or [])
            pts = {'window_id': n, 'start': lo, 'end': hi, 'clock': 'source_pts',
                   'audio_sha256': digest(audio), 'asr_success': bool(words), 'words': words,
                   'segments': speech, 'config': original_evidence['config'], 'model_files': model_hashes,
                   'package_versions': {p: importlib.metadata.version(p) for p in ('faster-whisper','ctranslate2','av')},
                   'extraction': 'Full decode; atrim by original audio PTS, then resample and reset WAV clock'}
            immutable(pts_path, encode(pts))
        verify_window(audio, pts, lo, hi)
        comparison = compare_window(rows, samples, pts)
        comparison.update(window_id=n, bounds=[lo,hi])
        comparison_path = out/f'window_{n}_speech_comparison.json'
        immutable(comparison_path, encode(comparison))
        links = [{'clock': clock, 'bounds': [lo,hi], 'audio_path': asset,
                  'audio_sha256': checksum, 'evidence_path': record, 'evidence_sha256': digest(out/record),
                  'comparison_path': comparison_path.name, 'comparison_sha256': digest(comparison_path),
                  'scores': comparison[clock]}
                 for clock, asset, checksum, record in (
                     ('decoded_samples', f'audio/window_{n}.wav', digest(sample_audio), f'v3_window_{n}_evidence.json'),
                     ('source_pts', f'audio/window_{n}_pts.wav', digest(audio), pts_path.name))]
        combined = {**samples, 'clock_comparisons': links}
        immutable(out/f'window_{n}_evidence.json', encode(combined))
        evidence['windows'].append(combined)
        comparisons.append(comparison)
        print(n, 'PTS words', len(pts['words']), 'F1 samples/PTS', comparison['decoded_samples']['f1'], comparison['source_pts']['f1'], flush=True)
    immutable(out/'asr_evidence.json', encode(evidence))
    immutable(out/'live_001.transcript_candidate.jsonl', (old/'live_001.transcript_candidate.jsonl').read_bytes())
    report = {**manifest, 'transcript_candidate_version': 'live001-audio-v4',
              'evidence_sha256': digest(out/'asr_evidence.json'), 'canonical_clock_verified': False,
              'reused_v3_assets': reused, 'v3_manifest_sha256': digest(old/'alignment_manifest.json'),
              'clock_comparisons': comparisons,
              'limitations': ['Speech similarity is diagnostic, not timestamp proof.',
                              'All 65 invalid rows remain unresolved; no canonical clock shift accepted.',
                              'Tester check_alignment.py hardcodes v3 path/version and cannot audit v4 without parameterization.']}
    immutable(out/'alignment_manifest.json', encode(report))
    for path, checksum in manifest['source_hashes'].items():
        if digest(root/path) != checksum:
            raise ValueError('Original changed during inference')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', default='data')
    parser.add_argument('--ffmpeg', default='ffmpeg')
    args = parser.parse_args()
    run(args.data_dir, args.ffmpeg)
