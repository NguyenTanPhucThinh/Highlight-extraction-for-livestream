"""Compare actual local speech under samples and PTS hypotheses; diagnostics only.

Uses the eight separately extracted WAVs in Data_clock_review/live_001.
No timestamps, annotations, text, or v3 alignment outputs are modified.
"""
from __future__ import annotations

import argparse
from collections import Counter
import importlib.metadata
import json
from pathlib import Path
import wave

from training.src.data.align_live import digest, encode, immutable, tokens

PAIRS = [(16, 82, 200, 220), (97, 97, 348, 397),
         (166, 176, 1112, 1130), (201, 201, 1380, 1418)]


def lexical_scores(reference, recognized):
    """Multiset unigram overlap and unique adjacent-bigram recall, keeping accents."""
    ref, hyp = Counter(tokens(reference)), Counter(tokens(recognized))
    overlap = sum((ref & hyp).values())
    precision = overlap / sum(hyp.values()) if hyp else 0.0
    recall = overlap / sum(ref.values()) if ref else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    rt, ht = tokens(reference), tokens(recognized)
    rb, hb = set(zip(rt, rt[1:])), set(zip(ht, ht[1:]))
    return {'precision': precision, 'recall': recall, 'f1': f1,
            'bigram_recall': len(rb & hb) / len(rb) if rb else 0.0,
            'reference_token_count': sum(ref.values()), 'asr_token_count': sum(hyp.values())}


def distinctive_vocabulary(rows):
    """Corpus-rare tokens (<=3 rows), >=4 characters, excluding generic fillers."""
    generic = {'mọi', 'người', 'mình', 'không', 'những', 'cũng', 'được', 'nhiều', 'thì', 'các', 'này', 'cho'}
    frequency = Counter(t for row in rows for t in set(tokens(row['text'])))
    return {t for t, count in frequency.items() if count <= 3 and len(t) >= 4 and t not in generic}


def reference_anchors(rows, first, last, start, end):
    """Use valid adjacent rows in fixed context; exclude every invalid duration."""
    anchors = []
    for idx in range(max(0, first - 2), min(len(rows), last + 3)):
        row = rows[idx]
        if row['start'] < row['end'] and row['start'] < end and row['end'] > start:
            anchors.append({'segment_idx': idx, **row})
    return anchors


def score_output(anchors, segments, rare):
    reference = ' '.join(row['text'] for row in anchors)
    recognized = ' '.join(s['text'] for s in segments)
    reference_rare = set(tokens(reference)) & rare
    confident = {t for s in segments if s['avg_logprob'] >= -1 and
                 s['no_speech_prob'] <= .6 and s['compression_ratio'] <= 2.4
                 for w in s['words'] if w['probability'] >= .8
                 for t in tokens(w['word'])}
    return {**lexical_scores(reference, recognized),
            'distinctive_reference_words': sorted(reference_rare),
            'confident_distinctive_matches': sorted(reference_rare & confident),
            'distinctive_recall': len(reference_rare & confident) / len(reference_rare) if reference_rare else None,
            'per_anchor': [{'segment_idx': r['segment_idx'],
                            **lexical_scores(r['text'], recognized)} for r in anchors]}


def run(data_dir='data', model_directory=None):
    root = Path(data_dir).resolve()
    out = root / 'Data_alignment/clock-comparison-v1'
    if out.resolve() != out:
        raise ValueError('Redirected comparison output')
    source = root / 'Data_processed/transcripts/live_001.jsonl'
    media = root / 'Data_raw/live_001/video.mp4'
    rows = [json.loads(line) for line in source.read_text(encoding='utf-8-sig').splitlines()]
    rare = distinctive_vocabulary(rows)
    if model_directory is None:
        cached = root / 'Data_alignment/models/small/models--Systran--faster-whisper-small/snapshots'
        choices = sorted(p for p in cached.glob('*') if (p / 'model.bin').is_file())
        if len(choices) != 1:
            raise ValueError('Select exactly one cached model snapshot with --model-directory')
        model_directory = choices[0]
    model_directory = Path(model_directory)
    model_hashes = {p.relative_to(model_directory).as_posix(): digest(p)
                    for p in sorted(model_directory.rglob('*')) if p.is_file()}
    config = {'language': 'vi', 'device': 'cpu', 'compute_type': 'int8', 'beam_size': 5,
              'word_timestamps': True, 'condition_on_previous_text': False,
              'vad_filter': False, 'temperature': 0.0, 'local_files_only': True}
    model = None
    results = []
    for first, last, start, end in PAIRS:
        pair = f'{first:03}_{last:03}'
        anchors = reference_anchors(rows, first, last, start, end)
        item = {'pair': pair, 'window': [start, end], 'reference_anchors': anchors, 'clocks': {}}
        for clock in ('samples', 'pts'):
            audio = root / f'Data_clock_review/live_001/{pair}_{clock}.wav'
            audio_hash = digest(audio)
            with wave.open(str(audio), 'rb') as wav:
                duration = wav.getnframes() / wav.getframerate()
                if abs(duration - (end-start)) > .05 or wav.getframerate() != 16000 or wav.getnchannels() != 1:
                    raise ValueError('Unexpected comparison WAV format/duration')
            evidence_path = out / f'{pair}_{clock}_asr.json'
            if evidence_path.exists():
                evidence = json.loads(evidence_path.read_text(encoding='utf-8'))
                if evidence['audio_sha256'] != audio_hash or evidence['config'] != config or evidence['model_files'] != model_hashes:
                    raise ValueError('Refusing stale or edited evidence')
            else:
                if model is None:
                    from faster_whisper import WhisperModel
                    model = WhisperModel(str(model_directory), device='cpu', compute_type='int8',
                                         cpu_threads=4, local_files_only=True)
                segments, info = model.transcribe(str(audio), language='vi', beam_size=5,
                                                  word_timestamps=True, condition_on_previous_text=False,
                                                  vad_filter=False, temperature=0.0)
                decoded = [{'start_local_sec': s.start, 'end_local_sec': s.end,
                            'text': s.text, 'avg_logprob': s.avg_logprob,
                            'no_speech_prob': s.no_speech_prob, 'compression_ratio': s.compression_ratio,
                            'words': [{'word': w.word, 'start_local_sec': w.start,
                                       'end_local_sec': w.end, 'probability': w.probability}
                                      for w in s.words or []]} for s in segments]
                evidence = {'audio_sha256': audio_hash, 'audio_path': audio.relative_to(root).as_posix(),
                            'duration_sec': duration, 'clock': clock, 'config': config,
                            'model_files': model_hashes, 'segments': decoded,
                            'language': info.language,
                            'package_versions': {n: importlib.metadata.version(n) for n in
                                                 ('faster-whisper', 'ctranslate2', 'av')}}
                immutable(evidence_path, encode(evidence))
            item['clocks'][clock] = {**score_output(anchors, evidence['segments'], rare),
                                    'asr_success': any(s['words'] for s in evidence['segments']),
                                    'evidence_sha256': digest(evidence_path)}
            print(pair, clock, json.dumps(item['clocks'][clock], ensure_ascii=True), flush=True)
        delta = item['clocks']['samples']['f1'] - item['clocks']['pts']['f1']
        item['samples_minus_pts_f1'] = delta
        item['diagnostic_preference'] = 'samples' if delta > .05 else 'pts' if delta < -.05 else 'inconclusive'
        results.append(item)
    report = {'purpose': 'Direct speech comparison of separately decoded clock hypotheses',
              'dataset_eligible': False, 'training_eligible': False, 'canonical_clock_verified': False,
              'source_transcript_sha256': digest(source), 'source_media_sha256': digest(media),
              'pairs': results,
              'limitations': ['Lexical overlap is diagnostic, not timestamp proof.',
                              'ASR substitutions, omissions, repetitions, music, and window boundaries affect scores.',
                              'Reference anchors are existing ASR text, not independent human ground truth.',
                              'No clock shift, recovery, annotation edit or positive-label change is authorized.'],
              'scoring': 'Multiset unigram P/R/F1; unique bigram recall; corpus-rare tokens in <=3 rows, >=4 characters, word probability >=0.8 with decoder risk filters.'}
    immutable(out / 'comparison_report.json', encode(report))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', default='data')
    parser.add_argument('--model-directory', type=Path)
    args = parser.parse_args()
    run(args.data_dir, args.model_directory)


if __name__ == '__main__':
    main()
