"""Local audio evidence for live_001 invalid durations; never a dataset release.

Requires faster-whisper in a separate Python 3.12 environment and ffmpeg on PATH.
Downloads public weights only. Audio is decoded and transcribed locally.
All evidence/candidates are immutable under Data_alignment/<version>/.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
from difflib import SequenceMatcher
import importlib.metadata
import json
import math
from pathlib import Path
import re
import subprocess
import unicodedata

WINDOWS = [(190, 235), (340, 405), (1095, 1145), (1370, 1445)]


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def tokens(text):
    return re.findall(r'[^\W_]+', unicodedata.normalize('NFC', text).casefold())


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False) + '\n').encode('utf-8')


def immutable(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if path.read_bytes() != content:
            raise ValueError(f'Preserving existing work: {path}')
    else:
        with path.open('xb') as f:
            f.write(content)


def matches(text, words, *, minimum=3):
    target = tokens(text)
    if len(target) < minimum or len(set(target)) < 3:
        return []
    flattened = []
    for i, word in enumerate(words):
        flattened.extend((token, i) for token in tokens(word['word']))
    found = []
    for i in range(len(flattened) - len(target) + 1):
        if [t for t, _ in flattened[i:i + len(target)]] == target:
            first, last = flattened[i][1], flattened[i + len(target) - 1][1]
            span = words[first:last + 1]
            start, end = span[0]['start'], span[-1]['end']
            if (all(math.isfinite(w['start']) and math.isfinite(w['end']) and
                    w['start'] < w['end'] and w['probability'] >= .8 and
                    not w.get('hallucination_risk', False) for w in span)
                    and 0 < end - start <= 45):
                found.append({'start': start, 'end': end, 'word_indices': [first, last]})
    return found


def packet_timeline(packets, *, decoded_packet_duration=None):
    """Map cumulative decoded audio seconds to original packet PTS, retaining gaps."""
    elapsed = 0.0
    mapping = []
    for packet in packets:
        # AAC packets decode to 1024 samples; container duration_time may include
        # missing-packet gaps and therefore is NOT decoded sample duration.
        duration = decoded_packet_duration if decoded_packet_duration is not None else float(packet['duration_time'])
        pts = float(packet['pts_time'])
        if not (math.isfinite(duration) and duration > 0 and math.isfinite(pts)):
            raise ValueError('Invalid packet clock')
        mapping.append({'decoded_start': elapsed, 'decoded_end': elapsed + duration, 'pts_start': pts})
        elapsed += duration
    return mapping


def to_pts(second, mapping):
    for packet in mapping:
        if packet['decoded_start'] <= second < packet['decoded_end']:
            return packet['pts_start'] + second - packet['decoded_start']
    raise ValueError('Time outside packet clock')


def build_candidate(rows, annotation, evidence):
    """Accept unique exact multi-token matches only with two local anchor checks.

    This deliberately refuses short/repeated utterances and overlapping spans.
    Anchor tests verify local time-axis consistency, not semantic ground truth.
    """
    # Exclude decoder-flagged hallucination/repetition spans from matching.
    for window in evidence['windows']:
        risky = [s for s in window.get('segments', []) if
                 s['compression_ratio'] > 2.4 or s['avg_logprob'] < -1 or s['no_speech_prob'] > .6]
        for word in window['words']:
            word['hallucination_risk'] = any(
                max(word['start'], s['start']) < min(word['end'], s['end']) for s in risky)
    endpoints = {s[k] for s in annotation['segments'] for k in ('start', 'end')}
    positives = {i for s in annotation['segments'] if s['type'] == 'highlight'
                 for i in range(s['start'], s['end'] + 1)}
    bad = [i for i, r in enumerate(rows) if r['start'] >= r['end']]
    if set(bad) & (endpoints | positives):
        raise ValueError('Invalid row affects protected endpoint/positive')
    frequencies = Counter(tuple(tokens(r['text'])) for r in rows)
    candidate, decisions, anchors = [], [], []
    for window in evidence['windows']:
        word_rows = window['words']
        checks = []
        for i, row in enumerate(rows):
            if i in bad or not window['start'] <= row['start'] < row['end'] <= window['end']:
                continue
            hits = matches(row['text'], word_rows)
            if len(hits) == 1:
                hit = hits[0]
                checks.append({'segment_idx': i, **hit,
                               'source_start': row['start'], 'source_end': row['end'],
                               'consistent': abs(hit['start'] - row['start']) <= 2 and
                                             abs(hit['end'] - row['end']) <= 2})
        mapping = evidence.get('packet_timeline', [])
        for check in checks:
            check['decoded_consistent'] = check['consistent']
            if mapping:
                check['pts_start'] = to_pts(check['start'], mapping)
                check['pts_end'] = to_pts(check['end'], mapping)
                check['pts_consistent'] = (abs(check['pts_start'] - check['source_start']) <= 2 and
                                           abs(check['pts_end'] - check['source_end']) <= 2)
        anchors.append({'window_id': window['window_id'], 'checks': checks})
    for i, row in enumerate(rows):
        output = {**row, 'segment_idx': i}
        output['timeline'] = 'source_transcript_clock_unverified'
        output['canonical_video_time_eligible'] = False
        if i not in bad:
            candidate.append(output)
            continue
        output.update(source_start=row['start'], source_end=row['end'], start=None, end=None,
                      timestamp_quarantined=True)
        decision = {'segment_idx': i, 'status': 'unresolved', 'reason': 'no_unique_supported_match'}
        target = tokens(row['text'])
        if len(target) < 3 or len(set(target)) < 3 or frequencies[tuple(target)] > 1:
            decision['reason'] = 'short_or_repeated_text_hallucination_risk'
        else:
            hits = []
            for window, anchor in zip(evidence['windows'], anchors):
                if not window['start'] <= row['start'] <= window['end']:
                    continue
                for hit in matches(row['text'], window['words']):
                    consistent = [a for a in anchor['checks'] if a['consistent']]
                    before = any(a['segment_idx'] < i and a['end'] <= hit['start'] for a in consistent)
                    after = any(a['segment_idx'] > i and a['start'] >= hit['end'] for a in consistent)
                    overlaps = any(j != i and r['start'] < r['end'] and
                                   max(r['start'], hit['start']) < min(r['end'], hit['end'])
                                   for j, r in enumerate(rows))
                    if before and after and not overlaps:
                        hits.append({**hit, 'window_id': window['window_id']})
            if len(hits) == 1:
                decision.update(status='recovered_candidate', reason='unique_exact_match_two_anchors', evidence=hits[0])
                if evidence.get('canonical_clock_verified', False):
                    output.update(start=hits[0]['start'], end=hits[0]['end'], timestamp_quarantined=False)
                else:
                    decision.update(status='unresolved', reason='audio_match_but_canonical_clock_unverified',
                                    decoded_candidate_start=hits[0]['start'], decoded_candidate_end=hits[0]['end'])
        output['alignment_decision'] = decision
        candidate.append(output)
        decisions.append(decision)
    return candidate, decisions, anchors


def run(data_dir, version, model_name, ffmpeg):
    root = Path(data_dir).resolve()
    if not re.fullmatch(r'[A-Za-z0-9_-]+', version):
        raise ValueError('Invalid version')
    out = root / 'Data_alignment' / version
    if out.resolve() != out:
        raise ValueError('Redirected output')
    transcript = root / 'Data_processed/transcripts/live_001.jsonl'
    labels = root / 'Data_processed/labels/live_001.json'
    media = root / 'Data_raw/live_001/video.mp4'
    provenance = {p.relative_to(root).as_posix(): digest(p) for p in (transcript, labels, media)}
    rows = [json.loads(line) for line in transcript.read_text(encoding='utf-8-sig').splitlines()]
    annotation = json.loads(labels.read_text(encoding='utf-8-sig'))
    config = {'model': model_name, 'language': 'vi', 'device': 'cpu', 'compute_type': 'int8',
              'beam_size': 5, 'word_timestamps': True, 'condition_on_previous_text': False,
              'vad_filter': False, 'temperature': 0.0}
    evidence_path = out / 'asr_evidence.json'
    if evidence_path.exists():
        evidence = json.loads(evidence_path.read_text(encoding='utf-8'))
        if evidence['source_hashes'] != provenance or evidence['config'] != config:
            raise ValueError('Existing evidence has different source/config')
    else:
        from faster_whisper import WhisperModel
        model_path = root / 'Data_alignment/models' / model_name.replace('/', '_')
        model = WhisperModel(model_name, device='cpu', compute_type='int8', cpu_threads=4,
                             download_root=str(model_path))
        evidence = {'source_hashes': provenance, 'config': config, 'windows': [],
                    'package_versions': {name: importlib.metadata.version(name) for name in
                                         ('faster-whisper', 'ctranslate2', 'av')},
                    'model_files': {p.relative_to(model_path).as_posix(): digest(p)
                                    for p in sorted(model_path.rglob('*')) if p.is_file()},
                    'ffmpeg_version': subprocess.run([ffmpeg, '-version'], capture_output=True,
                                                    text=True, check=True).stdout.splitlines()[0]}
        ffprobe = str(Path(ffmpeg).with_name('ffprobe' + Path(ffmpeg).suffix)) if Path(ffmpeg).parent != Path('.') else 'ffprobe'
        packets = json.loads(subprocess.run(
            [ffprobe, '-v', 'error', '-select_streams', 'a:0', '-show_packets',
             '-show_entries', 'packet=pts_time,duration_time', '-of', 'json', str(media)],
            capture_output=True, text=True, check=True).stdout)['packets']
        stream = json.loads(subprocess.run(
            [ffprobe, '-v', 'error', '-select_streams', 'a:0', '-show_entries',
             'stream=codec_name,sample_rate', '-of', 'json', str(media)],
            capture_output=True, text=True, check=True).stdout)['streams'][0]
        if stream['codec_name'] != 'aac':
            raise ValueError('Packet decoded clock currently supports AAC only')
        evidence['audio_stream'] = stream
        evidence['decoded_samples_per_packet'] = 1024
        evidence['packet_timeline'] = packet_timeline(
            packets, decoded_packet_duration=1024 / int(stream['sample_rate']))
        evidence['canonical_clock_verified'] = False
        evidence['clock_policy'] = 'Decode full audio gaplessly; compare decoded and original packet PTS anchors; no canonical global shift accepted'
        full_audio = out / 'audio' / 'full_gapless_16k.wav'
        full_audio.parent.mkdir(parents=True, exist_ok=True)
        if not full_audio.exists():
            subprocess.run([ffmpeg, '-nostdin', '-v', 'error', '-n', '-i', str(media),
                            '-vn', '-ar', '16000', '-ac', '1', '-c:a', 'pcm_s16le', str(full_audio)], check=True)
        evidence['gapless_audio_sha256'] = digest(full_audio)
        for n, (start, end) in enumerate(WINDOWS):
            audio = out / 'audio' / f'window_{n}.wav'
            audio.parent.mkdir(parents=True, exist_ok=True)
            if not audio.exists():
                subprocess.run([ffmpeg, '-nostdin', '-v', 'error', '-n', '-ss', str(start),
                                '-i', str(full_audio), '-t', str(end-start), '-vn', '-ar', '16000',
                                '-ac', '1', '-c:a', 'pcm_s16le', str(audio)], check=True)
            segments, info = model.transcribe(str(audio), language='vi', beam_size=5,
                                              word_timestamps=True, condition_on_previous_text=False,
                                              vad_filter=False, temperature=0.0)
            words, segment_evidence = [], []
            for segment in segments:
                segment_evidence.append({'start': start + segment.start, 'end': start + segment.end,
                                         'text': segment.text, 'avg_logprob': segment.avg_logprob,
                                         'no_speech_prob': segment.no_speech_prob,
                                         'compression_ratio': segment.compression_ratio})
                for word in segment.words or []:
                    words.append({'word': word.word, 'start': start + word.start,
                                  'end': start + word.end, 'probability': word.probability})
            evidence['windows'].append({'window_id': n, 'start': start, 'end': end,
                                        'audio_sha256': digest(audio), 'words': words,
                                        'segments': segment_evidence, 'language': info.language,
                                        'asr_success': bool(words)})
            immutable(out / f'window_{n}_evidence.json', encode(evidence['windows'][-1]))
            print(f'Window {n}: {len(words)} locally recognized words', flush=True)
        immutable(evidence_path, encode(evidence))
    for window in evidence['windows']:
        audio = out / 'audio' / f"window_{window['window_id']}.wav"
        if digest(audio) != window['audio_sha256']:
            raise ValueError('Window audio changed after evidence generation')
    candidate, decisions, anchors = build_candidate(rows, annotation, evidence)
    immutable(out / 'live_001.transcript_candidate.jsonl', b''.join(
        (json.dumps(r, ensure_ascii=False, sort_keys=True, allow_nan=False)+'\n').encode('utf-8') for r in candidate))
    report = {'live_id': 'live_001', 'transcript_candidate_version': version,
              'source_hashes': provenance, 'dataset_eligible': False, 'training_eligible': False,
              'human_review_required': True, 'asr_success_windows': sum(w['asr_success'] for w in evidence['windows']),
              'invalid_source_count': len(decisions),
              'recovered_candidate_count': sum(d['status'] == 'recovered_candidate' for d in decisions),
              'unresolved_count': sum(d['status'] == 'unresolved' for d in decisions),
              'decisions': decisions, 'anchor_evidence': anchors,
              'clock_comparison': {
                  'decoded_consistent_anchor_count': sum(a['decoded_consistent'] for w in anchors for a in w['checks']),
                  'pts_consistent_anchor_count': sum(a.get('pts_consistent', False) for w in anchors for a in w['checks']),
                  'canonical_clock_verified': False,
                  'policy': 'No global shift or interpolation; unresolved canonical times remain null'},
              'hypothesis_pts_samples': {str(t): to_pts(t, evidence['packet_timeline'])
                                         for t in (208, 356, 1120, 1407)},
              'diagnostic_anchor_hypotheses': [
                  {'window_id': w['window_id'], 'segment_idx': i,
                   'source_start': row['start'], 'source_end': row['end'],
                   'asr_decoded_start': s['start'], 'asr_decoded_end': s['end'],
                   'asr_pts_start': to_pts(s['start'], evidence['packet_timeline']),
                   'asr_pts_end': to_pts(s['end'], evidence['packet_timeline']),
                   'text_similarity': SequenceMatcher(None, tokens(row['text']), tokens(s['text'])).ratio(),
                   'accepted_as_anchor': False,
                   'note': 'Diagnostic only; approximate text similarity is not timing proof'}
                  for w in evidence['windows']
                  for i, row in enumerate(rows)
                  if row['start'] < row['end'] and w['start'] <= row['start'] <= w['end']
                  for s in sorted(w['segments'], key=lambda s: SequenceMatcher(
                      None, tokens(row['text']), tokens(s['text'])).ratio(), reverse=True)[:1]],
              'decoder_risk_segment_count': sum(
                  s['compression_ratio'] > 2.4 or s['avg_logprob'] < -1 or s['no_speech_prob'] > .6
                  for w in evidence['windows'] for s in w['segments']),
              'evidence_sha256': digest(evidence_path),
              'candidate_sha256': digest(out / 'live_001.transcript_candidate.jsonl')}
    immutable(out / 'alignment_manifest.json', encode(report))
    if any(digest(root / p) != h for p, h in provenance.items()):
        raise ValueError('Original source changed during run')
    print(json.dumps({k: report[k] for k in ('asr_success_windows', 'invalid_source_count',
                                            'recovered_candidate_count', 'unresolved_count')}))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', default='data')
    parser.add_argument('--version', default='live001-audio-v3')
    parser.add_argument('--model', default='small')
    parser.add_argument('--ffmpeg', default='ffmpeg')
    args = parser.parse_args()
    run(args.data_dir, args.version, args.model, args.ffmpeg)


if __name__ == '__main__':
    main()
