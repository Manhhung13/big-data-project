"""Giữ payload crawler và bổ sung hợp đồng dùng chung cho Batch/Speed."""
from datetime import datetime, timedelta, timezone
import json

VN = timezone(timedelta(hours=7))
KNOWN_UNITS = {name: 'THOUSAND_VND' for name in
               ('vnd_tradingview', 'dnse_tradingview', 'mas_tradingview')}


def publication_time(value):
    """CafeF dùng giờ Việt Nam; thời gian thiếu/hỏng giữ UNKNOWN, không lấy giờ crawl."""
    if not value:
        return None
    text = str(value).strip()
    try:
        at = datetime.fromisoformat(text.replace('Z', '+00:00'))
    except ValueError:
        at = None
        for fmt in ('%d/%m/%Y %H:%M', '%d/%m/%Y - %H:%M', '%H:%M %d/%m/%Y'):
            try:
                at = datetime.strptime(text, fmt)
                break
            except ValueError:
                continue
        if at is None:
            return None
    return at.replace(tzinfo=VN).astimezone(timezone.utc).isoformat() if at.tzinfo is None else at.astimezone(timezone.utc).isoformat()


def normalize_payload(payload):
    row = dict(payload)
    row['schema_version'] = '1.0'
    if 'symbol' in row:
        raw = str(row.get('timestamp') or row.get('bar_start') or '')
        at = datetime.fromisoformat(raw.replace('Z', '+00:00'))
        if at.tzinfo is None:
            raise ValueError('Stock timestamp must contain timezone')
        unit = row.get('source_price_unit') or KNOWN_UNITS.get(row.get('source'))
        if unit not in ('VND', 'THOUSAND_VND'):
            raise ValueError('Unknown source price unit; set source_price_unit explicitly')
        row.update(symbol=row['symbol'].strip().upper(), source_price_unit=unit,
                   source_timestamp=raw,
                   bar_start=at.astimezone(timezone.utc).replace(second=0, microsecond=0).isoformat())
    else:
        row['source_published_at'] = row.get('published_at')
        row['published_at'] = publication_time(row.get('published_at'))
        row['content_text'] = row.get('content_text', row.get('content'))
    return row


def serialize_payload(payload):
    return json.dumps(normalize_payload(payload), ensure_ascii=False, allow_nan=False).encode('utf-8')


def send_confirmed(producer, topic, records, key_field):
    """Không commit cache khi một Future gửi Kafka thất bại (flush không chứng minh ack)."""
    futures = [producer.send(topic, key=row[key_field], value=row) for row in records]
    for future in futures:
        future.get(timeout=30)
    producer.flush(timeout=30)


def decode_message(value):
    payload = json.loads(value.decode('utf-8'))
    if not isinstance(payload, dict):
        raise ValueError('Kafka payload must be a JSON object')
    return payload
