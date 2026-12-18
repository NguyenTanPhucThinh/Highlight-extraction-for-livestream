"""Read-only acceptance check for the assisted-v1 Parquet snapshot."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from hashlib import sha256

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from training.src.data.active_review import _human_decisions
from training.src.data.parquet_snapshot import SCHEMAS, splits as expected_splits
from training.src.data.review import load_release

DEFAULT_DATA = Path("data/Data_parquet/assisted-v1")


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA)
    args = parser.parse_args(argv)
    root = args.data_dir.resolve()
    try:
        release_root = root.parent.parent
        packets = load_release(release_root)
        decisions = _human_decisions(release_root, packets)
        names = ("segments", "products", "highlights")
        for name in (*[f"{n}.parquet" for n in names], "splits.json",
                     "dataset_manifest.json", "dataset_statistics.json"):
            require((root / name).is_file(), f"Missing {name}")

        tables = {name: pq.read_table(root / f"{name}.parquet") for name in names}
        schemas = {name: set(schema.split(", ")) for name, schema in SCHEMAS.items()}
        for name in names:
            expected_columns = {entry.rsplit(" ", 1)[0] for entry in schemas[name]}
            if name == 'segments':
                expected_columns.update({'product_id', 'product_name', 'highlight_id', 'label',
                                         'review_status', 'annotation_source', 'review_mode', 'review_annotation_version'})
            require(set(tables[name].schema.names) == expected_columns,
                    f"Unexpected {name} schema columns")
        rows = {name: tables[name].to_pylist() for name in names}
        segment_rows = rows["segments"]
        require(len(segment_rows) == 1370, "Unexpected segment count")
        by_key = {(r["live_id"], r["segment_idx"]): r for r in segment_rows}
        require(len(by_key) == len(segment_rows), "Duplicate segment key")

        quarantine = { (live, idx) for live, packet in packets.items()
                       for idx in packet["quarantined_segment_indices"] }
        require(len(quarantine) == 84, "Expected 84 released quarantined segments")
        require(not quarantine.intersection(by_key), "Quarantined segment appears in Parquet")
        source_rows = {(live, row["segment_idx"]): row for live, packet in packets.items()
                       for row in packet["rows"]}
        require(set(by_key) == set(source_rows), "Segment inventory differs from accepted release")
        for key, row in by_key.items():
            source = source_rows[key]
            require(row["text_raw"] == source["text"] and row["start_sec"] == source["start"]
                    and row["end_sec"] == source["end"]
                    and row["context_run_id"] == source["context_run_id"],
                    "Raw text, timestamp, or context run differs")
            decision = decisions[key[0]].get(key[1])
            label = {"positive": 1, "negative": 0, "uncertain": -2}.get(
                decision["decision"] if decision else None, -1)
            require(row["label"] == label, "Human label mismatch")
            require(row["legacy_positive"] is source["legacy_positive"], "Legacy hint mismatch")

        # Verify every joined product/highlight reference against its inclusive source interval.
        for row in segment_rows:
            key = (row["live_id"], row["segment_idx"])
            packet = packets[key[0]]
            catalog = {p['product_id']: p['name'] for p in packet['products']}
            products = [dict(p, product_name=catalog[p['product_id']]) for p in packet['intervals']
                        if p['type'] == 'product' and p['start_idx'] <= key[1] <= p['end_idx']]
            highlights = [h for h in rows['highlights'] if h['live_id'] == key[0]
                          and h['start_idx'] <= key[1] <= h['end_idx']]
            require(row["product_id"] == (products[0]["product_id"] if products else None)
                    and row["product_name"] == (products[0]["product_name"] if products else None),
                    "Product interval join mismatch")
            require(row["highlight_id"] == (highlights[0]["highlight_id"] if highlights else None),
                    "Highlight interval join mismatch")
        for name in ("products", "highlights"):
            expected = {(live, i['start_idx'], i['end_idx'], i['start_sec'], i['end_sec'])
                        for live, packet in packets.items() for i in packet['intervals'] if i['type'] == name[:-1]}
            actual = {(i['live_id'], i['start_idx'], i['end_idx'], i['start_sec'], i['end_sec']) for i in rows[name]}
            require(expected == actual, f'{name} interval mismatch')
            require(len(rows[name]) == len(set((r["live_id"], r["start_idx"], r["end_idx"])
                                                 for r in rows[name])), f"Duplicate {name} interval")

        split = json.loads((root / "splits.json").read_text(encoding="utf-8"))
        require(split == expected_splits(), "Split/fold assignment mismatch")
        main_groups = [set(split["train"]), {split["validation"]}, {split["test"]}]
        require(all(not (main_groups[i] & main_groups[j]) for i in range(3) for j in range(i)),
                "Main split groups overlap")
        for fold in split["folds"]:
            groups = [set(fold["train"]), {fold["validation"]}, {fold["test"]}]
            require(fold["enabled"] is False and all(not (groups[i] & groups[j])
                    for i in range(3) for j in range(i)), "Fold enabled or groups overlap")

        manifest_path = root / "dataset_manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        require(manifest.get("version") == "assisted-v1"
                and manifest.get("training_eligible") is False, "Manifest eligibility/version mismatch")
        hashes = manifest.get("sha256")
        required_artifacts = {"segments.parquet", "products.parquet", "highlights.parquet",
                              "splits.json", "dataset_statistics.json"}
        require(isinstance(hashes, dict) and required_artifacts <= hashes.keys(),
                "Manifest SHA256 inventory incomplete")
        for name, digest in hashes.items():
            path = root / name
            require(path.is_file() and sha256(path.read_bytes()).hexdigest() == digest,
                    f"Manifest SHA256 mismatch: {name}")
        json.loads((root / "dataset_statistics.json").read_text(encoding="utf-8"))
        print("Parquet snapshot acceptance checks passed (read-only; training_eligible=false).")
        return 0
    except (OSError, ValueError, KeyError, TypeError, ImportError) as exc:
        print(f"Parquet snapshot acceptance failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
