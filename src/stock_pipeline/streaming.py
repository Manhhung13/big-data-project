"""Kafka Structured Streaming with raw archive, event-time dedup and published baseline scoring.

All messages are archived before watermark filtering in an independent checkpointed query.
The detection query retains its own Bronze catalog; Batch catalog is read-only here.
"""
import argparse
import copy
import json

from stock_batch.cli import spark_session
from stock_batch.config import load_config


def prune_materialized_views(fs, checkpoint, batch_id, keep=3):
    """Giữ snapshot tính toán gần nhất; raw archive và catalog Bronze không bị đụng tới."""
    if keep < 2:
        raise ValueError('Keep at least current and previous view snapshots')
    root = checkpoint.rstrip('/') + '/views'
    removed = []
    for name, _ in fs.child_directories(root):
        number = name.removeprefix('batch=')
        if name.startswith('batch=') and number.isdigit() and int(number) <= batch_id - keep:
            fs.delete(root + '/' + name, recursive=True)
            removed.append(name)
    return removed


def process_batch(batch, batch_id, spark, cfg, checkpoint):
    cached = []
    try:
        return _process_batch(batch, batch_id, spark, cfg, checkpoint, cached)
    finally:
        for frame in cached:
            frame.unpersist()


def _process_batch(batch, batch_id, spark, cfg, checkpoint, cached):
    from pyspark.sql import functions as F
    from stock_batch.ingest.kafka import ingest_frames
    from stock_batch.lake import LakeReader
    from stock_batch.reference import trading_dates
    from stock_batch.schemas import empty
    from stock_batch.storage.catalog import Transaction
    from stock_batch.storage.fs import FileSystem
    from stock_batch.transforms.stock import clean_stock
    from stock_batch.transforms.news import clean_news
    from stock_batch.transforms.features import stock_features
    from stock_batch.transforms.density import news_density
    from stock_batch.transforms.events import historical_events
    from stock_batch.transforms.study import event_study
    from stock_pipeline.serving import adapt_frames, load_frames, reconcile_speed_events

    if batch.isEmpty():
        return
    speed_cfg = copy.deepcopy(cfg)
    speed_cfg['project']['data_root'] = cfg['project']['data_root'] + '/_speed'
    tx = Transaction(spark, speed_cfg, operation='speed-ingest')
    tx.begin(operation='speed-ingest', batch_id=batch_id)
    try:
        ingest_frames(spark, speed_cfg, tx, {
            'bronze_stock': batch.filter(F.col('topic') == cfg['kafka']['stock_topic']),
            'bronze_news': batch.filter(F.col('topic') == cfg['kafka']['news_topic'])})
        tx.commit()
    except Exception as exc:
        tx.fail(exc)
        raise
    speed = LakeReader(spark, speed_cfg)
    history = LakeReader(spark, cfg)  # one immutable Batch generation for this microbatch
    fs = FileSystem(spark, cfg['project']['data_root'])
    target = checkpoint + f'/views/batch={batch_id}'
    frames = {}

    def materialize(name, frame):
        # Cắt lineage trước khi dùng làm input bước kế tiếp, tránh tính lại toàn bộ DAG.
        path = target + '/' + name
        frame.write.mode('overwrite').parquet(path)
        result = spark.read.schema(frame.schema).parquet(path)
        frames[name] = result
        return result

    progress_path = checkpoint + '/observation.json'
    previous = fs.read_json(progress_path) or {}
    news, mapping, news_rejects, classified_news = clean_news(speed.read('bronze_news'), spark, cfg, cache_classified=True)
    cached.append(classified_news)
    # Watermark uses both topics, but market completion advances only on observed stock bars.
    accepted_stock, rejects, classified_stock = clean_stock(speed.read('bronze_stock'), spark, cfg, cache_classified=True)
    cached.append(classified_stock)
    observed = accepted_stock.agg(F.max('bar_end')).first()[0]
    frontier = max([x for x in [previous.get('frontier'), observed.isoformat() if observed else None] if x], default=None)
    if frontier is None:
        # Tin tức vẫn phục vụ được khi chưa có nến hợp lệ. Không tạo giá/frontier giả.
        frames = {name: empty(spark, name) for name in ['stock_price', 'stock_features',
                  'news_density', 'historical_events', 'event_analysis']}
        frames.update(news=news, news_stock_mapping=mapping)
        views = adapt_frames(history, frames=frames, origin='speed', version=speed.generation)
        counts = load_frames({'news': views['news']})
        report = dict(batch_id=batch_id, status='WAITING_FOR_STOCK', counts=counts,
                      baseline_status='NO_STOCK_FRONTIER')
        fs.write_json(checkpoint + f'/reports/{batch_id}.json', report, overwrite=True)
        print(json.dumps(report), flush=True)
        return
    day = spark.range(1).select(F.to_date(F.from_utc_timestamp(F.lit(frontier).cast('timestamp'),
                                                            'Asia/Ho_Chi_Minh'))).first()[0].isoformat()
    # Revisit the preceding trading day to finish OPEN events across session/day boundaries.
    dates = [d for d in trading_dates(cfg) if d <= day][-2:]
    if day not in dates:
        dates.append(day)
    stock = accepted_stock.filter(F.col('trade_date').cast('string').isin(*dates))
    stock = (history.read('stock_price', partitions=dates).filter(F.col('bar_end') <= F.lit(frontier).cast('timestamp'))
             .join(stock.select('symbol', 'bar_start'), ['symbol', 'bar_start'], 'left_anti')
             .unionByName(stock))
    stock = materialize('stock_price', stock)
    # Published historical news must not leak into replay before its publication time.
    old_news = history.read('news').filter(F.col('published_at') <= F.lit(frontier).cast('timestamp'))
    old_news = old_news.join(news.select('article_id'), 'article_id', 'left_anti')
    news = old_news.unionByName(news)
    mapping = history.read('news_stock_mapping').unionByName(mapping).dropDuplicates(['article_id', 'symbol'])
    news = materialize('news', news)
    mapping = materialize('news_stock_mapping', mapping)
    features = materialize('stock_features', stock_features(stock, spark, cfg).filter(
        F.col('window_end') <= F.lit(frontier).cast('timestamp')))
    density = materialize('news_density', news_density(news, mapping, spark, cfg, dates=dates).filter(
        F.col('window_end') <= F.lit(frontier).cast('timestamp')))
    pointer = history.published_baseline()
    pins_path = checkpoint + '/baseline_pins.json'
    pins = fs.read_json(pins_path) or {}
    if pointer:
        pins.setdefault(pointer['valid_for_trading_date'], pointer['baseline_version'])
        fs.write_json(pins_path, pins, overwrite=True)
    baseline = empty(spark, 'stock_baseline')
    for date in dates:
        if date in pins:
            baseline = baseline.unionByName(history.baseline_rows(pins[date]), allowMissingColumns=True)
    # Exact valid_for_trading_date match is enforced by B6; future/stale baseline is UNKNOWN.
    score_cfg = copy.deepcopy(cfg)
    score_cfg['batch']['event_merge_gap_minutes'] = 0  # stable realtime window identity
    events = materialize('historical_events', historical_events(features, density, baseline, news, mapping, score_cfg))
    materialize('event_analysis', event_study(events, features, density, spark, cfg, days=dates))
    views = adapt_frames(history, frames=frames, origin='speed', version=speed.generation, frontier=frontier)
    finalized = fs.read_json(history.root + '/_system/serving/finalized.json') or {}
    if finalized:
        views['events'] = views['events'].filter(~F.col('event_date').cast('string').isin(*finalized))
    counts = load_frames(views)
    removed = reconcile_speed_events(dates, frontier, speed.generation)
    report = dict(batch_id=batch_id, status='SERVED', counts=counts, frontier=frontier,
                  baseline_version=pins.get(day), published_baseline_version=(pointer or {}).get('baseline_version'),
                  baseline_status='PUBLISHED' if day in pins else 'NO_BASELINE', batch_generation=history.generation,
                  stale_speed_events_removed=removed)
    fs.write_json(checkpoint + f'/reports/{batch_id}.json', report, overwrite=True)
    fs.write_json(progress_path, {'frontier': frontier}, overwrite=True)
    prune_materialized_views(fs, checkpoint, batch_id)
    print(json.dumps(report, default=str), flush=True)


def main():
    from pyspark.sql import functions as F
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config', default='artifacts/current/config.yml')
    p.add_argument('--data-root')
    p.add_argument('--brokers', default='kafka:9092')
    p.add_argument('--checkpoint')
    p.add_argument('--watermark', default='10 minutes')
    p.add_argument('--max-offsets', type=int, default=20000)
    p.add_argument('--available-now', action='store_true')
    a = p.parse_args()
    cfg = load_config(path=a.config, root=a.data_root)
    spark = spark_session(cfg)
    checkpoint = a.checkpoint or cfg['project']['data_root'] + '/_checkpoints/speed-v1'
    queries = []
    try:
        raw = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', a.brokers)
               .option('subscribe', ','.join([cfg['kafka']['stock_topic'], cfg['kafka']['news_topic']]))
               .option('startingOffsets', 'earliest').option('includeHeaders', 'true')
               .option('maxOffsetsPerTrigger', a.max_offsets).option('failOnDataLoss', 'true').load())
        trigger = {'availableNow': True} if a.available_now else {'processingTime': '30 seconds'}
        # Raw archive has no watermark: late, malformed and duplicate messages remain recoverable.
        archive = (raw.writeStream.format('parquet').option('path', cfg['project']['data_root'] + '/bronze/kafka_archive')
                   .option('checkpointLocation', checkpoint + '/archive').trigger(**trigger).start())
        queries.append(archive)
        value = F.col('value').cast('string')
        parsed = raw.withColumn('event_time', F.coalesce(
            F.to_timestamp(F.get_json_object(value, '$.bar_start')),
            F.to_timestamp(F.get_json_object(value, '$.published_at')),
            # Thiếu published_at vẫn đi qua làm sạch/lưu tin; density chỉ dùng TRUSTED.
            F.to_timestamp(F.get_json_object(value, '$.crawled_at'))))
        accepted = (parsed.filter(F.col('event_time').isNotNull())
                    .withWatermark('event_time', a.watermark)
                    .dropDuplicatesWithinWatermark(['topic', 'partition', 'offset']))
        detection = (accepted.writeStream.foreachBatch(
            lambda frame, bid: process_batch(frame, bid, spark, cfg, checkpoint))
            .option('checkpointLocation', checkpoint + '/detection').trigger(**trigger).start())
        queries.append(detection)
        if a.available_now:
            for q in queries:
                q.awaitTermination()
            from datetime import datetime, timezone
            from stock_batch.storage.fs import FileSystem
            progress = {str(i): q.recentProgress for i, q in enumerate(queries)}
            path = checkpoint + '/reports/progress_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '.json'
            FileSystem(spark, cfg['project']['data_root']).write_json(path, progress, overwrite=True)
        else:
            # Query archive/detection nào chết cũng phải làm cả service báo lỗi.
            import time
            while True:
                for q in queries:
                    if not q.isActive:
                        raise RuntimeError(f'Streaming query stopped unexpectedly: {q.exception()}')
                time.sleep(1)
    finally:
        for q in queries:
            q.stop()
        spark.stop()


if __name__ == '__main__':
    main()
