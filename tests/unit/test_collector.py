import pytest
from stock_pipeline.collector import stock_records, rss_records, collect_sources


def test_stock_keeps_source_time_and_requires_zone():
    row = dict(symbol=' fpt ', timestamp='2026-11-10T09:16:58+07:00',
               open=50, high=51, low=49, close=50, volume=10, source='test')
    topic, key, result = list(stock_records([row], 'THOUSAND_VND'))[0]
    assert topic == 'stock-price-topic' and key == 'FPT'
    assert result['bar_start'] == '2026-11-10T02:16:00+00:00'
    assert result['source_timestamp'].endswith('02:16:58+00:00')
    row['timestamp'] = '2026-11-10T09:16:58'
    with pytest.raises(ValueError):
        list(stock_records([row], 'VND'))


def test_rss_missing_publication_is_not_invented():
    raw = b'<rss><channel><item><link>https://example.org/1</link><title>FPT news</title></item></channel></rss>'
    _, _, result = list(rss_records(raw, 'test'))[0]
    assert result['published_at'] is None
    assert result['title'] == 'FPT news'


def test_one_feed_failure_does_not_discard_other_sources():
    sources = {'news_rss': [{'url': 'failed', 'source': 'failed'}, {'url': 'good', 'source': 'good'}]}
    def fetcher(url):
        if url == 'failed':
            raise OSError('connection refused')
        return b'<rss><channel><item><link>https://example.org/1</link><title>FPT</title></item></channel></rss>'
    records, errors = collect_sources(sources, fetcher)
    assert len(records) == 1
    assert len(errors) == 1 and errors[0]['source'] == 'failed'
