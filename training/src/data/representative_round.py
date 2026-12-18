"""Stage 7C deterministic within-live sampling, without scores or human exports."""
from hashlib import sha256
from pathlib import Path

from training.src.data.m3_inputs import TRAIN
from training.src.data.m4_experiment import SNAPSHOT


def select(root: Path):
    """Plan ten missing-label rows per training live from the pinned snapshot.

    Hash ordering with seed 364 gives a reproducible uniform-style sample without
    replacement. Only label -1 is eligible; uncertain (-2) rows are excluded.
    """
    import pyarrow.parquet as pq

    path = root / 'Data_parquet/assisted-v1/segments.parquet'
    if sha256(path.read_bytes()).hexdigest() != SNAPSHOT:
        raise ValueError('Unexpected development snapshot')
    rows = pq.read_table(path, columns=['live_id', 'segment_idx', 'label'],
                         filters=[('live_id', 'in', list(TRAIN))]).to_pylist()
    seen = set()
    counts = {0: 0, 1: 0}
    candidates = {live: [] for live in TRAIN}
    for row in rows:
        live, idx, label = row['live_id'], row['segment_idx'], row['label']
        if (live not in candidates or type(idx) is not int or idx < 0
                or type(label) is not int or label not in (-2, -1, 0, 1)
                or (live, idx) in seen):
            raise ValueError('Invalid or duplicate training row')
        seen.add((live, idx))
        if label in counts:
            counts[label] += 1
        elif label == -1:
            candidates[live].append(idx)
    if counts != {0: 50, 1: 39}:
        raise ValueError('Unexpected confirmed training counts')
    queue = []
    for live in TRAIN:
        if len(candidates[live]) < 10:
            raise ValueError(f'Need ten missing-label rows in {live}')
        ordered = sorted(candidates[live], key=lambda idx: (
            sha256(f'364:{live}:{idx}'.encode()).hexdigest(), idx))
        queue.extend(dict(live_id=live, segment_idx=idx) for idx in ordered[:10])
    return dict(test_live='live_003', validation_live='live_004', train_lives=list(TRAIN),
                queue=queue, positive_count=counts[1], negative_count=counts[0],
                training_eligible=False, blockers=[], selection='uniform-within-live-v1')
