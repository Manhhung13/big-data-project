"""Kiểm tra hợp đồng giữa crawler của nhóm và Batch, cả lỗi ack Kafka."""
import json
import pytest
from data_ingestion.envelopes import normalize_payload, serialize_payload, send_confirmed, decode_message


def test_team_stock_contract_preserves_source_and_unit():
    raw = dict(symbol=' fpt ', timestamp='2026-11-26 09:15:56+07:00', source='mas_tradingview',
               open=50, high=51, low=49, close=50, volume=100)
    row = json.loads(serialize_payload(raw))
    assert row['schema_version'] == '1.0'
    assert row['bar_start'] == '2026-11-26T02:15:00+00:00'
    assert row['source_timestamp'] == raw['timestamp']
    assert row['source_price_unit'] == 'THOUSAND_VND'
    assert row['close'] == 50  # Batch sở hữu bước chuyển sang VND
    assert raw['symbol'] == ' fpt '
    raw['source'] = 'new_provider'
    with pytest.raises(ValueError, match='price unit'):
        normalize_payload(raw)


@pytest.mark.parametrize('published,expected', [
    ('2026-11-26T09:15:00', '2026-11-26T02:15:00+00:00'),
    ('26/11/2026 09:15', '2026-11-26T02:15:00+00:00'),
    (None, None), ('2 phút trước', None),
])
def test_news_never_invents_publication_time(published, expected):
    raw = dict(article_id='123', content='FPT công bố kết quả', published_at=published,
               crawled_at='2026-11-26T09:20:00+07:00')
    row = normalize_payload(raw)
    assert row['published_at'] == expected
    assert row['content_text'] == raw['content']
    assert row['source_published_at'] == published


def test_failed_kafka_future_cannot_be_treated_as_sent():
    class Producer:
        def send(self, *args, **kwargs):
            class KafkaFuture:
                def get(self, timeout):
                    raise RuntimeError('broker rejected write')
            return KafkaFuture()
        def flush(self, **kwargs):
            pass
    with pytest.raises(RuntimeError, match='broker rejected'):
        send_confirmed(Producer(), 'stock-price-topic', [{'symbol': 'FPT'}], 'symbol')


@pytest.mark.parametrize('payload', [b'{broken', b'[]', b'null', b'\xff'])
def test_poison_messages_are_explicitly_rejected(payload):
    with pytest.raises((ValueError, UnicodeDecodeError)):
        decode_message(payload)
