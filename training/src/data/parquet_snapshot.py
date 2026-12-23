"""Local PySpark joins and bounded PyArrow publication of a reviewed text snapshot."""
import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from training.src.data.review_diagnostic import TRAIN

INTERVAL = 'start_idx int, end_idx int, start_sec double, end_sec double'
SCHEMAS = {
    'segments': ('live_id string, segment_idx int, start_sec double, end_sec double, '
                 'duration_sec double, text_raw string, text_normalized string, context_run_id string, '
                 'transcript_version string, annotation_version string, audio_available boolean, '
                 'video_available boolean, legacy_positive boolean'),
    'products': 'live_id string, product_id string, product_name string, ' + INTERVAL,
    'highlights': 'live_id string, highlight_id string, ' + INTERVAL,
    'reviews': ('live_id string, segment_idx int, label int, review_status string, '
                'annotation_source string, review_mode string, review_annotation_version string'),
}


def splits():
    lives = sorted((*TRAIN, 'live_003', 'live_004'))
    folds = []
    for i, test in enumerate(lives):
        validation = lives[(i + 1) % len(lives)]
        folds.append(dict(train=sorted(set(lives) - {validation, test}), validation=validation,
                          test=test, enabled=False))
    return dict(train=list(TRAIN), validation='live_004', test='live_003', folds=folds,
                validation_mode='ai_assisted', independent_evaluation=False)


def check_rows(inputs, rows):
    key = lambda row: (row['live_id'], row['segment_idx'])
    source = {key(row): row for row in inputs['segments']}
    reviews = {key(row): row for row in inputs['reviews']}
    if (len(source) != len(inputs['segments']) or len(reviews) != len(inputs['reviews'])
            or not reviews.keys() <= source.keys() or len(rows) != len(source)
            or {key(row) for row in rows} != source.keys()):
        raise ValueError('Join lost or duplicated rows')
    for row in rows:
        original = source[key(row)]
        review = reviews.get(key(row), {})
        if (any(row[k] != v for k, v in {**original, **review}.items())
                or row['label'] != review.get('label', -1)
                or row['legacy_positive'] != (row['highlight_id'] is not None)):
            raise ValueError('Join changed source, human decision or legacy interval')


def join(spark, inputs):
    # JVM datasets avoid Python worker subprocesses and Hadoop native file I/O on Windows.
    from pyspark.sql import DataFrame
    jvm = spark.sparkContext._jvm
    for name, schema in SCHEMAS.items():
        values = [json.dumps(row, allow_nan=False) for row in inputs[name]]
        dataset = spark._jsparkSession.createDataset(values, jvm.org.apache.spark.sql.Encoders.STRING())
        reader = spark.read.schema(schema).option('mode', 'FAILFAST')
        frame = DataFrame(reader._jreader.json(dataset), spark)
        frame.createOrReplaceTempView(name)
    result = spark.sql('''
        SELECT s.*, p.product_id, p.product_name, h.highlight_id,
               coalesce(r.label, -1) AS label, coalesce(r.review_status, 'unlabeled') AS review_status,
               coalesce(r.annotation_source, 'unlabeled') AS annotation_source,
               r.review_mode, r.review_annotation_version
        FROM segments s LEFT JOIN products p ON s.live_id=p.live_id
          AND s.segment_idx BETWEEN p.start_idx AND p.end_idx
        LEFT JOIN highlights h ON s.live_id=h.live_id
          AND s.segment_idx BETWEEN h.start_idx AND h.end_idx
        LEFT JOIN reviews r ON s.live_id=r.live_id AND s.segment_idx=r.segment_idx
        ORDER BY s.live_id,s.segment_idx
    ''')
    frames = {'segments': result, 'products': spark.table('products').orderBy('live_id','start_idx'),
              'highlights': spark.table('highlights').orderBy('live_id','start_idx')}
    output = {name: [row.asDict() for row in df.collect()] for name, df in frames.items()}
    check_rows(inputs, output['segments'])
    for name in ('products', 'highlights'):
        if output[name] != sorted(inputs[name], key=lambda x: (x['live_id'], x['start_idx'])):
            raise ValueError('Interval parity failed')
    return output


def dump(path, obj):
    path.write_text(json.dumps(obj, indent=2, sort_keys=True, allow_nan=False) + '\n', encoding='utf8')


def publish(root, output, source_hashes, spark_version):
    import pyarrow as pa
    import pyarrow.parquet as pq
    parent = root / 'Data_parquet'
    dest = parent / 'assisted-v1'
    if dest.resolve() != dest or dest.exists():
        raise ValueError('Destination exists or is redirected; refusing overwrite')
    parent.mkdir(exist_ok=True)
    stats = {name: len(rows) for name, rows in output.items()}
    stats['unique_products'] = len({(r['live_id'], r['product_id']) for r in output['products']})
    stats['labels'] = dict(Counter(str(r['label']) for r in output['segments']))
    stats['by_live'] = dict(Counter(r['live_id'] for r in output['segments']))
    with TemporaryDirectory(dir=parent) as tmp:
        stage = Path(tmp) / 'snapshot'
        stage.mkdir()
        for name, rows in output.items():
            path = stage / f'{name}.parquet'
            table = pa.Table.from_pylist(rows)
            pq.write_table(table, path, compression='snappy')
            if pq.read_table(path).to_pylist() != rows:
                raise ValueError('Parquet round trip changed rows')
        dump(stage / 'splits.json', splits())
        dump(stage / 'dataset_statistics.json', stats)
        hashes = {p.name: sha256(p.read_bytes()).hexdigest() for p in stage.iterdir()}
        dump(stage / 'dataset_manifest.json', dict(version='assisted-v1', inputs=source_hashes,
             sha256=hashes, spark=spark_version, pyarrow=pa.__version__, training_eligible=False,
             event_scoring_eligible=False, independent_evaluation=False, feature_allowlist=['text_raw','text_normalized']))
        stage.rename(dest)
    return stats


def build(root):
    from training.src.data.parquet_inputs import tables
    from training.src.data.assisted_validation import load_validation
    from training.src.data.review_progress import collect_progress
    from pyspark.sql import SparkSession
    root = root.resolve()

    def snapshot():
        return dict(release=sha256((root/'Data_text_release/v1/dataset_manifest.json').read_bytes()).hexdigest(),
                    consensus=sha256((root/'Data_consensus_suggestions/v1/live_004.json').read_bytes()).hexdigest(),
                    reviews=sorted(x['sha256'] for x in collect_progress(root)['exports']))

    hashes = snapshot()
    validation = load_validation(root)
    inputs = tables(root)
    if len(inputs['segments']) != 1370 or any(r['live_id'] == 'live_003' for r in inputs['reviews']):
        raise ValueError('Unexpected scope or test decisions in development snapshot')
    if not os.getenv('JAVA_HOME'):
        import jdk4py
        os.environ['JAVA_HOME'] = str(jdk4py.JAVA_HOME)
    os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
    spark = (SparkSession.builder.master('local[2]').appName('offline-review-snapshot')
             .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '4')
             .config('spark.ui.showConsoleProgress', 'false').getOrCreate())
    try:
        output = join(spark, inputs)
        val = [(r['segment_idx'], r['text_raw'], r['label']) for r in output['segments'] if r['live_id']=='live_004']
        if val != validation or hashes != snapshot():
            raise ValueError('Validation mismatch or changed inputs')
        return publish(root, output, hashes, spark.version)
    finally:
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    print(json.dumps(build(parser.parse_args().data_dir)))
