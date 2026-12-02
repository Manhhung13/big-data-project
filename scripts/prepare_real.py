"""Read source Parquet without mutation; emit Kafka envelopes and observed reference files."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys
import subprocess

import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'stock_market_serving_dashboard_v2'))
from import_parquet import clean_stock, parse_news_time


def stock_payload(row, price_unit):
    ts = pd.Timestamp(row['timestamp'])
    if ts.tzinfo is None:
        raise ValueError('stock timestamp must contain timezone')
    return dict(schema_version='1.0', symbol=row['symbol'], source=row['source'],
                source_price_unit=price_unit, source_timestamp=ts.isoformat(),
                bar_start=ts.floor('min').tz_convert('UTC').isoformat(),
                **{k: float(row[k]) for k in ('open', 'high', 'low', 'close')},
                volume=int(row['volume']))


def source_files(root, symbols=None):
    """Nhận cả layout cũ và Parquet phân vùng tháng của nhánh crawl-data."""
    grouped = {}
    for path in sorted((root / 'bronze/stock').rglob('*.parquet')):
        symbol = path.stem.split('_')[0]
        if not symbols or symbol in symbols:
            grouped.setdefault(symbol, []).append(path)
    return grouped


def latest_timestamp(files):
    """Đọc footer trước; tránh dựng 1.110 PyArrow Dataset chỉ để tìm ngày cuối."""
    latest = None
    for path in files:
        parquet = pq.ParquetFile(path)
        index = parquet.schema_arrow.names.index('timestamp')
        stats = [parquet.metadata.row_group(i).column(index).statistics
                 for i in range(parquet.num_row_groups)]
        if stats and all(s is not None and s.has_min_max for s in stats):
            at = max(pd.Timestamp(s.max).tz_convert('UTC') for s in stats)
        else:
            at = pd.to_datetime(parquet.read(columns=['timestamp']).to_pandas().timestamp,
                                format='mixed', utc=True).max()
        if not pd.isna(at) and (latest is None or at > latest):
            latest = at
    if latest is None:
        raise ValueError('No timestamp in source Parquet')
    return latest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    default_source = ROOT / 'data' if (ROOT / 'data/bronze').exists() else ROOT / 'stock_market_serving_dashboard_v2/big-data-project-crawl-data/data'
    p.add_argument('--data-root', type=Path, default=default_source)
    p.add_argument('--out', type=Path, default=ROOT / 'artifacts/current')
    p.add_argument('--days', type=int, default=365)
    p.add_argument('--symbols', nargs='*')
    p.add_argument('--price-unit', choices=['VND', 'THOUSAND_VND'], required=True,
                   help='Explicit source-unit assumption; source Parquet has no unit metadata')
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    reference = a.out / 'reference'
    reference.mkdir(exist_ok=True)
    grouped = source_files(a.data_root, a.symbols)
    if not grouped:
        raise SystemExit('No source stock Parquet found')
    latest = latest_timestamp(f for files in grouped.values() for f in files)
    start = (latest.tz_convert('Asia/Ho_Chi_Minh').normalize() - pd.Timedelta(days=a.days - 1)).tz_convert('UTC') if a.days else pd.Timestamp('1970-01-01', tz='UTC')
    end = (latest.tz_convert('Asia/Ho_Chi_Minh').normalize() + pd.Timedelta(days=1)).tz_convert('UTC')
    sessions, symbol_dates, counts, source_hashes = set(), {}, {}, {}
    spool = a.out / 'envelopes.jsonl'
    with spool.open('w', encoding='utf-8') as out:
        for symbol, files in grouped.items():
            pieces = []
            for f in files:
                source_hashes[str(f.relative_to(a.data_root))] = hashlib.sha256(f.read_bytes()).hexdigest()
                pieces.append(pq.ParquetFile(f).read().to_pandas())
            frame, quality = clean_stock(pd.concat(pieces, ignore_index=True))
            frame = frame[(frame.timestamp >= start) & (frame.timestamp < end)]
            counts[symbol] = dict(quality, selected=len(frame))
            if frame.empty:
                continue
            local = frame.timestamp.dt.tz_convert('Asia/Ho_Chi_Minh')
            for symbol in frame.symbol.unique():
                symbol_dates[symbol] = (local.min().date().isoformat(), local.max().date().isoformat())
            # Observed dates, fixed pilot session intervals; do not assert official holidays.
            sessions.update(d.isoformat() for d in local.dt.date.unique())
            for row in frame.to_dict('records'):
                payload = stock_payload(row, a.price_unit)
                out.write(json.dumps(dict(topic='stock-price-topic', key=row['symbol'],
                                          value=json.dumps(payload, ensure_ascii=False)), ensure_ascii=False) + '\n')
        news_files = sorted((a.data_root / 'bronze/news').rglob('*.parquet'))
        n = 0
        for news_path in news_files:
            source_hashes[str(news_path.relative_to(a.data_root))] = hashlib.sha256(news_path.read_bytes()).hexdigest()
            for row in pq.ParquetFile(news_path).read().to_pandas().to_dict('records'):
                try:
                    published = parse_news_time(row['published_at'])
                except (ValueError, TypeError):
                    published = None
                if published is not None and not start - pd.Timedelta(days=1) <= published < end:
                    continue
                crawled = parse_news_time(row['crawled_at'])
                payload = dict(schema_version='1.0', article_id=row['article_id'], title=row['title'],
                               url=row['url'], content_text=row.get('content'), source=row['source'],
                               published_at=published.isoformat() if published is not None else None,
                               crawled_at=crawled.isoformat())
                out.write(json.dumps(dict(topic='news-topic', key=row['url'],
                                          value=json.dumps(payload, ensure_ascii=False)), ensure_ascii=False) + '\n')
                n += 1
    with (reference / 'symbol_master.csv').open('w', encoding='utf-8', newline='') as out:
        writer = csv.writer(out)
        writer.writerow(['symbol', 'exchange', 'company_name', 'aliases', 'effective_from', 'effective_to'])
        master_path = ROOT / 'data_ingestion/reference_symbols.csv'
        master = {}
        if master_path.exists():
            with master_path.open(encoding='utf-8-sig') as inp:
                master = {r['symbol']: r for r in csv.DictReader(inp)}
        for symbol, (lo, hi) in sorted(symbol_dates.items()):
            row = master.get(symbol, {})
            # Alias gây nhầm đã được nhóm streaming loại bỏ; giữ quyết định này.
            aliases = [x.strip() for x in row.get('aliases', symbol).split('|')
                       if x.strip() and not (symbol == 'HPG' and x.strip() == 'Dung Quất')]
            writer.writerow([symbol, 'HOSE', row.get('company_name', symbol), '|'.join(aliases), lo, hi])
    with (reference / 'trading_calendar.csv').open('w', encoding='utf-8', newline='') as out:
        writer = csv.writer(out)
        writer.writerow(['exchange', 'trading_date', 'session_id', 'session_start', 'session_end', 'is_trading_day', 'calendar_version'])
        for day in sorted(sessions):
            for session, lo, hi in [('morning', '09:00', '11:30'), ('afternoon', '13:00', '14:45')]:
                writer.writerow(['HOSE', day, session, lo, hi, 'true', 'observed_source_v1'])
    # Use dev statistical policy; replace only reference paths. Originals stay untouched.
    config = (ROOT / 'configs/dev/config.yml').read_text(encoding='utf-8')
    config = config.replace('shuffle_partitions: 4', 'shuffle_partitions: 16')
    config = config.replace('source_priority: {provider_a: 1, provider_b: 2}',
                            'source_priority: {vnd_tradingview: 1, dnse_tradingview: 2, mas_tradingview: 3, vnstock: 4}')
    config = config.replace('reference/trading_calendar.csv', 'artifacts/real/reference/trading_calendar.csv')
    config = config.replace('reference/symbol_master.csv', 'artifacts/real/reference/symbol_master.csv')
    # Config references the chosen output, also supports a different path under the repository.
    rel = a.out.resolve().relative_to(ROOT).as_posix()
    config = config.replace('artifacts/real/reference/', rel + '/reference/')
    (a.out / 'config.yml').write_text(config, encoding='utf-8')
    report = dict(stock=counts, news=n, start=min(sessions), end=max(sessions),
                  trading_days=len(sessions), symbols=sorted(symbol_dates), price_unit_assumption=a.price_unit,
                  reference_policy='Observed dates; pilot HOSE hours; team company aliases; not official exchange calendar',
                  minute_policy='floor timestamp to minute; source_timestamp retained; session-end ATC quarantined',
                  source_sha256=source_hashes,
                  crawl_commit=subprocess.check_output(['git', 'rev-parse', 'origin/crawl-data'], cwd=ROOT, text=True).strip())
    (a.out / 'source_manifest.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps({k:v for k,v in report.items() if k not in ('stock','source_sha256')}, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
