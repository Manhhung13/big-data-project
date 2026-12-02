"""Poll configured OHLCV JSON and RSS sources, send contract envelopes to Kafka.

Provider URLs are supplied by the team; no market data or news is invented.
The stock endpoint returns a JSON array (or {"data": [...]}) with timestamp,
symbol, open/high/low/close/volume/source and timezone-aware timestamps.
"""
import argparse
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

from stock_batch.rules import clean_text


def fetch(url):
    req = Request(url, headers={'User-Agent': 'BigDataAcademicCollector/1.0'})
    with urlopen(req, timeout=30) as response:
        return response.read()


def utc(value):
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if dt.tzinfo is None:
        raise ValueError('Source timestamp must contain timezone')
    return dt.astimezone(timezone.utc).isoformat()


def stock_records(data, unit):
    if unit not in ('VND', 'THOUSAND_VND'):
        raise ValueError('Set stock.price_unit to VND or THOUSAND_VND')
    rows = data['data'] if isinstance(data, dict) else data
    for row in rows:
        at = datetime.fromisoformat(utc(row.get('bar_start') or row['timestamp']))
        payload = dict(schema_version='1.0', symbol=row['symbol'].strip().upper(),
                       source=row['source'], source_price_unit=unit,
                       source_timestamp=at.isoformat(), bar_start=at.replace(second=0, microsecond=0).isoformat(),
                       **{k: row[k] for k in ('open', 'high', 'low', 'close', 'volume')})
        yield 'stock-price-topic', payload['symbol'], payload


def rss_records(data, source):
    tree = ET.fromstring(data)
    now = datetime.now(timezone.utc).isoformat()
    for item in tree.findall('.//item'):
        url, title = item.findtext('link'), clean_text(item.findtext('title'))
        if not url or not title:
            continue
        published = item.findtext('pubDate')
        at = parsedate_to_datetime(published) if published else None
        if at and at.tzinfo is None:
            raise ValueError('RSS pubDate must contain timezone')
        payload = dict(schema_version='1.0', article_id=hashlib.sha256(url.encode()).hexdigest()[:24],
                       url=url, title=title, source=source, crawled_at=now,
                       published_at=at.astimezone(timezone.utc).isoformat() if at else None,
                       content_text=clean_text(item.findtext('description')))
        yield 'news-topic', url, payload


def collect_sources(sources, fetcher=fetch):
    records, errors = [], []
    stock = sources.get('stock', {})
    if stock.get('url'):
        try:
            records.extend(stock_records(json.loads(fetcher(stock['url'])), stock.get('price_unit')))
        except (OSError, ValueError) as exc:
            errors.append({'source': 'stock', 'error': str(exc)})
    for feed in sources.get('news_rss', []):
        try:
            records.extend(rss_records(fetcher(feed['url']), feed['source']))
        except (OSError, ValueError, ET.ParseError) as exc:
            errors.append({'source': feed['source'], 'error': str(exc)})
    return records, errors


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--sources', required=True, type=Path)
    p.add_argument('--config', default='artifacts/full/config.yml')
    p.add_argument('--brokers', default='kafka:9092')
    p.add_argument('--state', default='/opt/project/artifacts/collector.sqlite')
    p.add_argument('--once', action='store_true')
    a = p.parse_args()
    sources = json.loads(a.sources.read_text(encoding='utf-8-sig'))
    if not sources.get('stock', {}).get('url') and not sources.get('news_rss'):
        raise SystemExit('Configure stock.url and/or news_rss in the source file')
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=a.brokers, acks='all', retries=3,
                             request_timeout_ms=15000, max_block_ms=30000)
    Path(a.state).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(a.state)
    db.execute('CREATE TABLE IF NOT EXISTS sent (digest TEXT PRIMARY KEY)')
    try:
        while True:
            pending = {}
            records, errors = collect_sources(sources)
            for topic, key, payload in records:
                identity = dict(payload)
                identity.pop('crawled_at', None)
                digest = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
                if not db.execute('SELECT 1 FROM sent WHERE digest=?', (digest,)).fetchone():
                    pending[digest] = (topic, key, json.dumps(payload, ensure_ascii=False, allow_nan=False))
            if pending:
                futures = [producer.send(topic, key=key.encode('utf-8'), value=value.encode('utf-8'))
                           for topic, key, value in pending.values()]
                for future in futures:
                    future.get(timeout=30)
                producer.flush(timeout=30)
                db.executemany('INSERT OR IGNORE INTO sent VALUES (?)', [(d,) for d in pending])
                db.commit()  # commit only after Kafka acknowledges the writes
            print(json.dumps({'collected_at': datetime.now(timezone.utc).isoformat(),
                              'sent': len(pending), 'source_errors': errors}), flush=True)
            if a.once:
                if errors:
                    raise SystemExit('Some sources failed; inspect source_errors')
                break
            time.sleep(max(10, int(sources.get('poll_seconds', 60))))
    finally:
        db.close()
        producer.close(timeout=30)


if __name__ == '__main__':
    main()
