"""Integration boundaries: preserve unknown flags and real-data schema translation."""
import pytest
from pyspark.sql import functions as F
from stock_batch.schemas import empty, get
from stock_pipeline.serving import adapt_frames


@pytest.mark.spark
def test_adapter_keeps_nulls_and_merges_horizons(spark):
    from datetime import datetime
    at = datetime(2026, 10, 7, 3, 5)
    frames = {name: empty(spark, name) for name in ['stock_price', 'stock_features', 'news',
              'news_stock_mapping', 'news_density', 'historical_events', 'event_analysis']}
    event = dict(event_id='batch-hash', symbol='FPT', event_time=at, event_type='PRICE_ONLY',
                 status='PARTIAL_BASELINE', price_flag=True, volume_flag=None, news_flag=False,
                 baseline_version='bl1', price_state='ANOMALY', volume_state='UNKNOWN_INSUFFICIENT_BASELINE',
                 news_state='NORMAL')
    frames['historical_events'] = spark.createDataFrame([event], get('historical_events'))
    frames['event_analysis'] = spark.createDataFrame([
        dict(event_id='batch-hash', horizon='30m', return_after=0.02, is_complete=True),
        dict(event_id='batch-hash', horizon='1h', return_after=None, missing_reason='MISSING_FUTURE_BARS')
    ], get('event_analysis'))
    class Reader:
        generation = 5
    result = adapt_frames(Reader(), frames=frames)['events'].first().asDict()
    assert result['volume_anomaly'] is None
    assert result['return_after_30m'] == 0.02
    assert result['return_after_1h'] is None
    assert result['batch_event_id'] == 'batch-hash'
    assert result['source_version'] == 5
    views = adapt_frames(Reader(), frames=frames, origin='speed', frontier=at.isoformat())
    result = views['events'].first().asDict()
    assert result['status'] == 'OPEN'
    assert result['return_after_30m'] is None


@pytest.mark.spark
def test_density_and_news_mapping(spark):
    from datetime import datetime
    frames = {name: empty(spark, name) for name in ['stock_price', 'stock_features', 'news',
              'news_stock_mapping', 'news_density', 'historical_events', 'event_analysis']}
    at = datetime(2026, 10, 7, 3, 5)
    frames['news_density'] = spark.createDataFrame([
        dict(symbol='FPT', window_start=at, window_size='1h', news_count=2)
    ], get('news_density'))
    frames['news'] = spark.createDataFrame([
        dict(article_id='a1', title='FPT update', canonical_url='https://example.org/1', published_at=at),
        dict(article_id='a2', title='Macro', canonical_url='https://example.org/2', published_at=at)
    ], get('news'))
    frames['news_stock_mapping'] = spark.createDataFrame([
        dict(article_id='a1', symbol='FPT', rule_id='ticker')
    ], get('news_stock_mapping'))
    class Reader:
        generation = 1
    views = adapt_frames(Reader(), frames=frames)
    assert views['density'].first()['window_minutes'] == 60
    assert {r['symbol'] for r in views['news'].collect()} == {'FPT', '__UNMAPPED__'}
    assert 'content_text' not in views['news'].columns


@pytest.mark.spark
def test_vnd_money_is_not_a_stock_mention(spark):
    from stock_batch.transforms.news import alias_pattern
    texts = [('Bơm thêm 100 tỷ VND vào thị trường', False),
             ('Cổ phiếu VND công bố báo cáo', True),
             ('CTCP Chứng khoán VNDirect (VND)', True)]
    rows = (spark.createDataFrame(texts, 'text string, expected boolean')
            .withColumn('pattern', alias_pattern(F.lit('VND')))
            .withColumn('matched', F.expr('text RLIKE pattern')).collect())
    assert all(r.matched == r.expected for r in rows)


@pytest.mark.spark
def test_news_reaches_serving_without_a_stock_frontier(spark, cfg, monkeypatch):
    import json
    from datetime import datetime
    from stock_pipeline.streaming import process_batch
    from stock_batch.storage.fs import FileSystem
    import stock_pipeline.serving as serving
    captured = {}

    def load(views):
        captured.update({key: frame.count() for key, frame in views.items()})
        return captured

    monkeypatch.setattr(serving, 'load_frames', load)
    payload = dict(schema_version='1.0', article_id='n1', title='Thị trường hôm nay',
                   content_text='Tin tài chính', source='cafef', url='https://cafef.vn/test-1.chn',
                   published_at=None, crawled_at='2026-10-01T02:00:00Z')
    rows = [('news-topic', 0, 0, datetime(2026, 10, 1, 2), b'n1', json.dumps(payload).encode())]
    batch = spark.createDataFrame(rows, 'topic string, partition int, offset long, timestamp timestamp, key binary, value binary')
    checkpoint = cfg['project']['data_root'] + '/checkpoint'
    process_batch(batch, 0, spark, cfg, checkpoint)
    report = FileSystem(spark, cfg['project']['data_root']).read_json(checkpoint + '/reports/0.json')
    assert report['status'] == 'WAITING_FOR_STOCK'
    assert captured == {'news': 1}
    assert report['baseline_status'] == 'NO_STOCK_FRONTIER'


@pytest.mark.spark
def test_provisional_batch_density_has_no_unobserved_future_grid(spark):
    from datetime import datetime
    frames = {name: empty(spark, name) for name in ['stock_price', 'stock_features', 'news',
              'news_stock_mapping', 'news_density', 'historical_events', 'event_analysis']}
    frames['stock_price'] = spark.createDataFrame([
        dict(symbol='FPT', bar_start=datetime(2026, 12, 2, 2, 0), bar_end=datetime(2026, 12, 2, 2, 1))
    ], get('stock_price'))
    frames['news_density'] = spark.createDataFrame([
        dict(symbol='FPT', window_start=datetime(2026, 12, 2, 1, 55), window_end=datetime(2026, 12, 2, 2),
             event_date=datetime(2026, 12, 2).date(), window_size='5m', news_count=0),
        dict(symbol='FPT', window_start=datetime(2026, 12, 2, 2, 0), window_end=datetime(2026, 12, 2, 2, 5),
             event_date=datetime(2026, 12, 2).date(), window_size='5m', news_count=0)
    ], get('news_density'))
    class Reader:
        generation = 1
    views = adapt_frames(Reader(), frames=frames, provisional_from='2026-12-02')
    rows = views['density'].collect()
    assert len(rows) == 1
    assert rows[0]['batch_finalized'] is False
