"""CLI for historical Bronze loading, Kafka replay, Batch serving and baseline publication."""
import argparse
import hashlib
import json
from pathlib import Path

from stock_batch.cli import spark_session
from stock_batch.config import load_config
from stock_batch.lake import LakeReader


def envelope_frame(spark, path):
    from pyspark.sql import Window, functions as F
    # Deterministic offset per topic, allowing a repeated import to deduplicate in Bronze.
    raw = spark.read.schema('topic string, key string, value string').json(path)
    return (raw.withColumn('partition', F.lit(0))
            .withColumn('offset', (F.row_number().over(Window.partitionBy('topic').orderBy('key', 'value')) - 1).cast('long'))
            .withColumn('timestamp', F.current_timestamp())
            .withColumn('key', F.col('key').cast('binary')).withColumn('value', F.col('value').cast('binary')))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config', default='artifacts/current/config.yml')
    p.add_argument('--data-root', default=None)
    sub = p.add_subparsers(dest='command', required=True)
    for name in ['load-bronze', 'replay-kafka']:
        q = sub.add_parser(name)
        q.add_argument('--input', default='/opt/project/artifacts/current/envelopes.jsonl')
        if name == 'replay-kafka':
            q.add_argument('--brokers', default='kafka:9092')
    q = sub.add_parser('serve')
    q.add_argument('--start')
    q.add_argument('--end')
    q.add_argument('--provisional-from', help='Dates from here remain mutable by Speed')
    q.add_argument('--only', nargs='+', choices=['price', 'features', 'news', 'density', 'events'])
    q.add_argument('--finalize-start', help='First fully scored Batch date; reconcile Speed event buckets')
    q.add_argument('--finalize-end')
    q = sub.add_parser('publish-latest-baseline')
    q.add_argument('--for-date', help='Publish this computed date, preserving any newer active baseline')
    q = sub.add_parser('refresh-observed-reference')
    q.add_argument('--out', type=Path)
    q = sub.add_parser('archive-source')
    q.add_argument('--source', default='/opt/project/data/bronze')
    q.add_argument('--snapshot', required=True)
    q = sub.add_parser('audit')
    q.add_argument('--out', default='artifacts/current/verification.json')
    q.add_argument('--allow-speed', action='store_true')
    q.add_argument('--provisional-from')
    q = sub.add_parser('finalize')
    q.add_argument('--start', required=True)
    q.add_argument('--end', required=True)
    a = p.parse_args()
    cfg = load_config(path=a.config, root=a.data_root)
    spark = spark_session(cfg)
    try:
        if a.command == 'load-bronze':
            from pyspark.sql import functions as F
            from stock_batch.ingest.kafka import ingest_frames
            from stock_batch.storage.catalog import Transaction
            # Fixed topic names distinguish Parquet snapshot import from real Kafka offsets.
            digest = hashlib.sha256()
            with Path(a.input).open('rb') as source:
                for block in iter(lambda: source.read(1024 * 1024), b''):
                    digest.update(block)
            prefix = 'parquet-' + digest.hexdigest()[:16] + '-'
            raw = envelope_frame(spark, a.input).withColumn('topic', F.concat(F.lit(prefix), 'topic')).cache()
            tx = Transaction(spark, cfg, operation='parquet-import')
            tx.begin(operation='parquet-import', input=a.input)
            try:
                result = ingest_frames(spark, cfg, tx, {
                    'bronze_stock': raw.filter(F.col('topic') == prefix + 'stock-price-topic'),
                    'bronze_news': raw.filter(F.col('topic') == prefix + 'news-topic')})
                tx.commit()
            except Exception as exc:
                tx.fail(exc)
                raise
            finally:
                raw.unpersist()
        elif a.command == 'replay-kafka':
            raw = spark.read.schema('topic string, key string, value string').json(a.input)
            (raw.select('topic', 'key', 'value').write.format('kafka')
             .option('kafka.bootstrap.servers', a.brokers).save())
            result = {'status': 'REPLAYED_HISTORICAL_DATA', 'input': a.input}
        elif a.command == 'serve':
            from stock_pipeline.serving import adapt_frames, load_frames
            reader = LakeReader(spark, cfg)
            views = adapt_frames(reader, a.start, a.end, provisional_from=a.provisional_from)
            if a.only:
                views = {name: views[name] for name in a.only}
            result = load_frames(views)
            if a.provisional_from:
                from stock_pipeline.serving import remove_unobserved_batch_density
                from pyspark.sql import functions as F
                frontier = reader.read('stock_price').agg(F.max('bar_end')).first()[0]
                result['unobserved_density_removed'] = remove_unobserved_batch_density(a.provisional_from, frontier.isoformat())
            if a.finalize_start or a.finalize_end:
                if not (a.finalize_start and a.finalize_end):
                    raise ValueError('pass both --finalize-start and --finalize-end')
                from stock_pipeline.serving import finalize_serving
                result['superseded_speed_events_removed'] = finalize_serving(reader, a.finalize_start, a.finalize_end)
        elif a.command == 'finalize':
            from stock_pipeline.serving import finalize_serving
            result = {'superseded_speed_events_removed': finalize_serving(LakeReader(spark, cfg), a.start, a.end)}
        elif a.command == 'archive-source':
            from stock_pipeline.archive import archive_source
            result = archive_source(spark, cfg, a.source, a.snapshot)
        elif a.command == 'refresh-observed-reference':
            from stock_pipeline.reference import refresh_from_bronze
            result = refresh_from_bronze(spark, cfg)
            if a.out:
                a.out.parent.mkdir(parents=True, exist_ok=True)
                a.out.write_text(json.dumps(result, indent=2), encoding='utf-8')
        elif a.command == 'audit':
            from stock_pipeline.audit import audit
            result = audit(spark, cfg, a.out, allow_speed=a.allow_speed, provisional_from=a.provisional_from)
        else:
            from stock_batch.serving import publish_baseline
            reader = LakeReader(spark, cfg)
            rows = reader.read('stock_baseline').select('valid_for_trading_date', 'baseline_version').distinct()
            if a.for_date:
                rows = rows.filter(rows.valid_for_trading_date.cast('string') == a.for_date)
            row = rows.orderBy(rows.valid_for_trading_date.desc()).first()
            if not row:
                raise ValueError('No baseline exists; run B5 first')
            pointer = reader.published_baseline()
            if pointer and str(pointer['valid_for_trading_date']) > str(row.valid_for_trading_date):
                result = {'status': 'PRESERVED_NEWER_BASELINE', 'baseline_version': pointer['baseline_version']}
            else:
                result = publish_baseline(spark, cfg, row.baseline_version)
        print(json.dumps(result, default=str, ensure_ascii=False, indent=2))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
