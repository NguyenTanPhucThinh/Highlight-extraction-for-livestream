"""Đổi transcript (jsonl, mỗi dòng {"start","end","text"}) thành tasks.json để import vào Label Studio.

Chạy:  python transcript_to_tasks.py live_001=../data/transcripts/live_001.jsonl [live_002=...] -o tasks.json
"""
import argparse
import json
import sys

sys.stdout.reconfigure(encoding="utf-8")  # console Windows mặc định không in được tiếng Việt


def mmss(sec):
    return f"{int(sec) // 60:02d}:{int(sec) % 60:02d}"


def load_task(video_id, path):
    segs = []
    with open(path, encoding="utf-8-sig") as f:  # utf-8-sig: chịu được file có BOM
        for line in f:
            if line.strip():
                s = json.loads(line)
                # author hiện thành nhãn giờ trước mỗi câu; start/end (giây) giữ lại để export đổi ra thời gian
                segs.append({"author": mmss(s["start"]), "start": s["start"], "end": s["end"], "text": s["text"]})
    assert segs, f"{path}: transcript rỗng"
    return {"data": {"video_id": video_id, "transcript": segs}}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("items", nargs="+", help="<live_id>=<đường dẫn transcript.jsonl>")
    ap.add_argument("-o", "--out", default="tasks.json")
    a = ap.parse_args()
    tasks = [load_task(*i.split("=", 1)) for i in a.items]
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(tasks, f, ensure_ascii=False, indent=1)
    print(f"đã ghi {len(tasks)} task vào {a.out}")
