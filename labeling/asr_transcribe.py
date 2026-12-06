"""Chạy ASR (PhoWhisper) trên video, ghi data/transcripts/<live_id>.jsonl (mỗi dòng {"start","end","text"}, giây).

Chạy:  python asr_transcribe.py live_001=<đường dẫn video.mp4> [live_002=...] [--model vinai/PhoWhisper-large]
Kiểm tra: mở file .jsonl, đối chiếu vài câu với video theo mốc giờ; số câu và thời lượng in ở cuối mỗi live.
Cần: torch (CUDA), transformers, ffmpeg trong PATH.
"""
import argparse
import json
import os
import sys
import time

import torch
from transformers import pipeline

sys.stdout.reconfigure(encoding="utf-8")


GAP, MAX_LEN = 0.7, 12.0  # ngắt câu khi lặng > 0,7 s, hoặc cắt cứng khi câu dài > 12 s
SOFT_LEN, SOFT_GAP = 6.0, 0.2  # câu đã dài > 6 s thì ngắt ở khoảng lặng >= 0,2 s đầu tiên


def group_words(words):
    """PhoWhisper chỉ cho mốc từng từ (không có mốc câu): gom từ thành câu."""
    sents, cur, last_end = [], [], 0.0
    for w in words:
        s, e = w["timestamp"]
        s = last_end if s is None else s
        e = s + 0.3 if e is None or e < s else e  # từ cuối bị cắt có thể thiếu mốc
        dur = s - cur[0][0] if cur else 0.0
        if cur and (s - last_end > GAP or e - cur[0][0] > MAX_LEN or (dur > SOFT_LEN and s - last_end >= SOFT_GAP)):
            sents.append(cur)
            cur = []
        cur.append((s, e, w["text"]))
        last_end = e
        if w["text"].rstrip()[-1:] in ".?!":
            sents.append(cur)
            cur = []
    if cur:
        sents.append(cur)
    out = []
    for c in sents:
        text = "".join(x[2] for x in c).strip()
        if text:
            out.append({"start": round(c[0][0], 2), "end": round(c[-1][1], 2), "text": text})
    return out


def transcribe(pipe, video, out_path):
    # shortcut: không có VAD, đoạn im lặng/nhạc có thể ra câu ảo; nâng cấp bằng VAD nếu thấy nhiều
    out = pipe(video, chunk_length_s=30, stride_length_s=5, return_timestamps="word", batch_size=1,  # mốc từ cần giữ attention, batch lớn hết VRAM 6 GB
               generate_kwargs={"language": "vi", "task": "transcribe"})
    sents = group_words(out["chunks"])
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8", newline="\n") as f:
        for s in sents:
            f.write(json.dumps(s, ensure_ascii=False) + "\n")
    return len(sents), sents[-1]["end"] if sents else 0.0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("items", nargs="+", help="<live_id>=<video.mp4>")
    ap.add_argument("--model", default="vinai/PhoWhisper-large")
    ap.add_argument("--out", default="../data/transcripts")
    a = ap.parse_args()
    dev = "cuda" if torch.cuda.is_available() else "cpu"
    pipe = pipeline("automatic-speech-recognition", model=a.model, device=dev,
                    dtype=torch.float16 if dev == "cuda" else torch.float32)
    for item in a.items:
        live_id, video = item.split("=", 1)
        t0 = time.time()
        n, last = transcribe(pipe, video, os.path.join(a.out, live_id + ".jsonl"))
        print(f"{live_id}: {n} câu, tới giây {last:.0f} ({last/60:.1f} phút), chạy {(time.time()-t0)/60:.1f} phút", flush=True)
