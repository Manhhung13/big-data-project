"""Adapt pinned Spark views to the dashboard contract without losing unknown states."""
import json
import sys
from pathlib import Path

SERVING_ROOT = Path(__file__).resolve().parents[2] / 'stock_market_serving_dashboard_v2'
sys.path.insert(0, str(SERVING_ROOT))


def adapt_frames(reader, start=None, end=None, *, frames=None, origin='batch', version=None,
                 frontier=None, provisional_from=None):
    from pyspark.sql import functions as F
    frames = frames or {}

    def read(name):
        return frames[name] if name in frames else reader.read(name, start=start, end=end)

    version = version or reader.generation
    now = F.current_timestamp()

    def common(df):
        if origin == 'batch' and provisional_from:
            day_columns = [F.col(c).cast('date') for c in ('trade_date', 'event_date', 'publish_date') if c in df.columns]
            for c in ('timestamp', 'window_start', 'published_at', 'crawled_at'):
                if c in df.columns:
                    day_columns.append(F.to_date(F.from_utc_timestamp(F.col(c), 'Asia/Ho_Chi_Minh')))
            day = F.coalesce(*day_columns) if day_columns else F.lit(None).cast('date')
            finalized = F.coalesce(day < F.lit(provisional_from).cast('date'), F.lit(False))
        else:
            finalized = F.lit(origin == 'batch')
        return (df.withColumn('origin', F.lit(origin)).withColumn('source_version', F.lit(version).cast('long'))
                .withColumn('processed_at', now).withColumn('batch_finalized', finalized))

    price = read('stock_price').withColumnRenamed('bar_start', 'timestamp')
    features = (read('stock_features').withColumnRenamed('return_simple', 'return')
                .withColumnRenamed('volume_sum', 'volume'))
    density = (read('news_density').withColumn('window_minutes',
               F.when(F.col('window_size') == '1h', 60).otherwise(
                   F.regexp_extract('window_size', r'(\d+)', 1).cast('int'))))
    if origin == 'batch' and provisional_from:
        # B4 có grid cho cả ngày để học baseline; Serving chỉ hiện phần đã quan sát.
        frontier = price.agg(F.max('bar_end')).first()[0]
        density = density.filter((F.col('event_date') < F.lit(provisional_from).cast('date')) |
                                 (F.col('window_end') <= F.lit(frontier).cast('timestamp')))
    # Read all mappings: a multi-symbol article remains one news document per symbol.
    mapping = frames.get('news_stock_mapping')
    if mapping is None:
        mapping = reader.read('news_stock_mapping')
    news = (read('news').join(mapping.select('article_id', 'symbol', 'rule_id', 'matched_alias'),
                             'article_id', 'left')
            .withColumn('symbol', F.coalesce('symbol', F.lit('__UNMAPPED__')))
            .withColumnRenamed('canonical_url', 'url').withColumnRenamed('rule_id', 'mapping_rule')
            .drop('content_text'))
    events = read('historical_events').withColumnRenamed('event_id', 'batch_event_id')
    analysis = read('event_analysis')
    for horizon, suffix in [('30m', '30m'), ('1h', '1h'), ('1tradingday', '1d')]:
        a = analysis.filter(F.col('horizon') == horizon).select(
            F.col('event_id').alias('_analysis_id'),
            F.col('return_after').alias(f'return_after_{suffix}'),
            F.col('missing_reason').alias(f'analysis_missing_reason_{suffix}'),
            *([F.col('return_before').alias('return_before_30m'),
               F.col('news_count_before').alias('news_count_before_30m'),
               F.col('news_count_after').alias('news_count_after_30m')] if horizon == '30m' else []))
        events = events.join(a, events.batch_event_id == a._analysis_id, 'left').drop('_analysis_id')
    for old, new in [('price_flag', 'price_anomaly'), ('volume_flag', 'volume_anomaly'),
                     ('news_flag', 'news_burst'), ('z_return', 'return_zscore'),
                     ('z_volume', 'volume_zscore'), ('z_news', 'news_zscore')]:
        events = events.withColumnRenamed(old, new)
    events = events.withColumn('baseline_quality', F.col('status'))
    if origin == 'speed':
        events = events.withColumn('status', F.when(
            F.expr('event_time + INTERVAL 30 MINUTES') <= F.lit(frontier).cast('timestamp'),
            'COMPLETED').otherwise('OPEN'))
        # Future grid rows contain zero news, not observed after-event measurements.
        for col in ['return_after_30m', 'return_after_1h', 'return_after_1d', 'news_count_after_30m']:
            minutes = 60 if col.endswith('_1h') else 1440 if col.endswith('_1d') else 30
            events = events.withColumn(col, F.when(
                F.expr(f'event_time + INTERVAL {minutes} MINUTES') <= F.lit(frontier).cast('timestamp'),
                F.col(col)))
    return {k: common(v) for k, v in dict(price=price, features=features, news=news,
                                         density=density, events=events).items()}


def load_frames(views, *, refresh=True):
    from elasticsearch.helpers import streaming_bulk
    from es_common import es_client
    from init_indexes import ensure_indexes
    from serving_sink import INDEXES, normalize_document, upsert_action
    counts = {}
    with es_client() as es:
        ensure_indexes(es)
        for kind, frame in views.items():
            def actions():
                for row in frame.toJSON().toLocalIterator():
                    key, doc = normalize_document(kind, json.loads(row))
                    yield upsert_action(INDEXES[kind], key, doc)
            n = 0
            for ok, item in streaming_bulk(es, actions(), chunk_size=1000, max_retries=3,
                                           raise_on_error=False):
                if not ok:
                    raise RuntimeError(f'Serving write failed: {item}')
                n += 1
            counts[kind] = n
            if refresh:
                es.indices.refresh(index=INDEXES[kind])
    return counts


def finalize_speed_events(start, end, *, index=None):
    """Remove superseded speed buckets only in an explicitly completed Batch date range."""
    from datetime import date, datetime, timedelta
    from zoneinfo import ZoneInfo
    from es_common import es_client, EVENTS
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if last < first:
        raise ValueError('invalid finalization interval')
    vn = ZoneInfo('Asia/Ho_Chi_Minh')
    lo = datetime.combine(first, datetime.min.time(), vn).isoformat()
    hi = datetime.combine(last + timedelta(days=1), datetime.min.time(), vn).isoformat()
    with es_client() as es:
        return es.delete_by_query(index=index or EVENTS, refresh=True, conflicts='abort', query={'bool':{'filter':[
            {'term':{'origin':'speed'}}, {'range':{'event_time':{'gte':lo,'lt':hi}}}]}})['deleted']


def reconcile_speed_events(dates, frontier, version, *, index=None):
    """Xóa event Speed đã mất tín hiệu sau khi tính lại; chỉ trong phạm vi đã quan sát.

    Event còn tồn tại vừa được upsert với version hiện tại; Batch và các ngày khác giữ nguyên.
    """
    from es_common import es_client, EVENTS
    if not dates or type(version) is not int or version < 1:
        raise ValueError('Require recomputed dates and a positive catalog version')
    with es_client() as es:
        return es.delete_by_query(index=index or EVENTS, refresh=True, conflicts='abort', query={
            'bool': {'filter': [
                {'term': {'origin': 'speed'}}, {'terms': {'event_date': list(dates)}},
                {'range': {'event_time': {'lte': frontier}}},
                {'range': {'source_version': {'lt': version}}}
            ]}})['deleted']


def remove_unobserved_batch_density(day, frontier):
    """Dọn grid tương lai của ngày tạm đã được phiên bản Serving cũ ghi sẵn."""
    from es_common import es_client, DENSITY
    with es_client() as es:
        return es.delete_by_query(index=DENSITY, refresh=True, conflicts='abort', query={'bool': {'filter': [
            {'term': {'origin': 'batch'}}, {'term': {'event_date': day}},
            {'range': {'window_end': {'gt': frontier}}}
        ]}})['deleted']


def finalize_serving(reader, start, end):
    from stock_batch.storage.fs import FileSystem
    from stock_batch.jobs.pipeline import date_list
    fs = FileSystem(reader.spark, reader.root)
    path = reader.root + '/_system/serving/finalized.json'
    finalized = fs.read_json(path) or {}
    for day in date_list(start, end):
        finalized[day] = reader.generation
    fs.write_json(path, finalized, overwrite=True)
    return finalize_speed_events(start, end)
