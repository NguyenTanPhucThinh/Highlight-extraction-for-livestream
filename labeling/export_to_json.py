"""Đổi export JSON (full) của Label Studio thành labels/<video_id>.json theo quy ước nhãn, kèm kiểm tra ràng buộc.

Chạy:     python export_to_json.py export.json -o ../data/labels [--annotator an]
Tự kiểm:  python export_to_json.py --selftest
"""
import argparse
import json
import os
import sys

sys.stdout.reconfigure(encoding="utf-8")  # console Windows mặc định không in được tiếng Việt
GUIDELINE = "0.3"


def parse_products(texts):
    prods = []
    for line in "\n".join(texts).splitlines():
        if line.strip():
            pid, _, name = line.partition("|")
            prods.append({"product_id": pid.strip(), "name": name.strip()})
    return prods


def convert(task, annotator):
    data = task["data"]
    para = data["transcript"]
    ann = task["annotations"][-1]  # bản gán mới nhất
    regions, ids, prod_texts = {}, {}, []
    for r in ann["result"]:
        if r["from_name"] == "label":
            v = r["value"]
            i, j = int(v["start"]), int(v["end"])  # chỉ số câu, gồm cả hai đầu
            regions[r["id"]] = {"type": v["paragraphlabels"][0], "start": para[i]["start"], "end": para[j]["end"]}
        elif r["from_name"] == "product_id":
            ids[r["id"]] = r["value"]["text"][0].strip()
        elif r["from_name"] == "products":
            prod_texts += r["value"]["text"]
    segs = []
    for rid, s in regions.items():
        if s["type"] == "product":
            s["product_id"] = ids.get(rid, "")
        s["note"] = ""
        segs.append(s)
    segs.sort(key=lambda s: s["start"])
    return {"video_id": data["video_id"], "annotator": annotator, "guideline_version": GUIDELINE,
            "products": parse_products(prod_texts), "segments": segs}


def validate(lab):
    err = []
    segs = lab["segments"]
    valid_ids = {p["product_id"] for p in lab["products"]} | {"unknown"}
    for s in segs:
        if not s["start"] < s["end"]:
            err.append(f"start >= end: {s}")
        if s["type"] == "product" and s["product_id"] not in valid_ids:
            err.append(f"product_id '{s['product_id']}' không có trong danh sách sản phẩm: {s['start']}-{s['end']}")
        if s["type"] == "highlight" and "product_id" in s:
            err.append(f"highlight không được ghi product_id: {s['start']}-{s['end']}")
    for t in ("product", "highlight"):
        xs = [s for s in segs if s["type"] == t]
        for a, b in zip(xs, xs[1:]):
            if b["start"] < a["end"]:
                err.append(f"hai đoạn {t} chồng nhau: {a['start']}-{a['end']} và {b['start']}-{b['end']}")
    prods = [s for s in segs if s["type"] == "product"]
    for h in (s for s in segs if s["type"] == "highlight"):
        if not any(p["start"] <= h["start"] and h["end"] <= p["end"] for p in prods):
            err.append(f"highlight không nằm trọn trong một đoạn product: {h['start']}-{h['end']}")
    return err


def selftest():
    para = [{"start": i * 10.0, "end": i * 10.0 + 10, "text": "x", "author": ""} for i in range(6)]
    R = lambda id, fn, val: {"id": id, "from_name": fn, "value": val}
    task = {"data": {"video_id": "live_x", "transcript": para}, "annotations": [{"result": [
        R("a", "label", {"start": "0", "end": "3", "paragraphlabels": ["product"]}),
        R("a", "product_id", {"text": ["p1"]}),
        R("b", "label", {"start": "1", "end": "1", "paragraphlabels": ["highlight"]}),
        R("c", "label", {"start": "4", "end": "5", "paragraphlabels": ["product"]}),
        R("c", "product_id", {"text": ["p9"]}),
        R("d", "products", {"text": ["p1 | Son\np2 | Kem"]}),
    ]}]}
    lab = convert(task, "t")
    assert lab["segments"][0] == {"type": "product", "start": 0.0, "end": 40.0, "product_id": "p1", "note": ""}
    assert lab["segments"][1]["type"] == "highlight" and lab["segments"][1]["start"] == 10.0
    assert [p["product_id"] for p in lab["products"]] == ["p1", "p2"]
    assert validate(lab) == [f"product_id 'p9' không có trong danh sách sản phẩm: 40.0-60.0"]
    print("selftest OK")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("export", nargs="?")
    ap.add_argument("-o", "--out", default="../data/labels")
    ap.add_argument("--annotator", default="an")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args()
    if a.selftest:
        selftest()
        sys.exit()
    os.makedirs(a.out, exist_ok=True)
    bad = False
    for task in json.load(open(a.export, encoding="utf-8-sig")):
        if not task.get("annotations"):
            continue
        lab = convert(task, a.annotator)
        errs = validate(lab)
        for e in errs:
            print(f"[{lab['video_id']}] LỖI: {e}")
        bad |= bool(errs)
        if not errs:  # chỉ ghi file đã hợp lệ
            path = os.path.join(a.out, lab["video_id"] + ".json")
            json.dump(lab, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
            print(f"đã ghi {path}")
    sys.exit(1 if bad else 0)
