"""Bổ sung ngày có nến thật vào lịch pilot; không suy đoán ngày nghỉ hay dữ liệu giá."""
import csv
import os
from pathlib import Path
from stock_batch.config import repository_root


def _write(path, fields, rows):
    path = Path(path)
    temporary = path.with_suffix('.csv.tmp')
    with temporary.open('w', encoding='utf-8', newline='') as out:
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(temporary, path)


def extend_observed(cfg, observations):
    """Chỉ mở rộng dictionary đã có, chỉ thêm lịch cho ngày quan sát được từ giá thật.

    Gọi khi Speed đã dừng; Batch và Speed dùng chung phiên pilot đã khai báo.
    """
    root = repository_root()
    paths = {key: root / cfg['market'][key] for key in ('symbol_file', 'calendar_file')}
    # Tránh sửa reference gốc của nhóm: chỉ sửa artifact đã được chuẩn bị riêng.
    for path in paths.values():
        if not path.resolve().is_relative_to((root / 'artifacts').resolve()):
            raise ValueError('Observed reference updates require files under artifacts/')
    with paths['symbol_file'].open(encoding='utf-8') as inp:
        reader = csv.DictReader(inp)
        symbol_fields, symbols = reader.fieldnames, list(reader)
    known = {r['symbol']: r for r in symbols}
    valid = [(symbol, day) for symbol, day in observations if symbol in known]
    for symbol, day in valid:
        row = known[symbol]
        if row.get('effective_to') and day > row['effective_to']:
            row['effective_to'] = day
    with paths['calendar_file'].open(encoding='utf-8') as inp:
        reader = csv.DictReader(inp)
        calendar_fields, calendar = reader.fieldnames, list(reader)
    existing = {(r['exchange'], r['trading_date']) for r in calendar}
    added = []
    for symbol, day in sorted(set(valid)):
        exchange = known[symbol]['exchange']
        if (exchange, day) in existing:
            continue
        for session, lo, hi in [('morning', '09:00', '11:30'), ('afternoon', '13:00', '14:45')]:
            calendar.append(dict(exchange=exchange, trading_date=day, session_id=session,
                                 session_start=lo, session_end=hi, is_trading_day='true',
                                 calendar_version='observed_live_v1'))
        existing.add((exchange, day))
        added.append(day)
    _write(paths['symbol_file'], symbol_fields, symbols)
    _write(paths['calendar_file'], calendar_fields, calendar)
    return {'added_dates': sorted(added), 'latest_observed_date': max((day for _, day in valid), default=None),
            'policy': 'observed dates; pilot HOSE session hours'}


def refresh_from_bronze(spark, cfg):
    from pyspark.sql import functions as F
    from stock_batch.lake import LakeReader
    from stock_batch.transforms.stock import parse_stock
    parsed = parse_stock(LakeReader(spark, cfg).read('bronze_stock'))
    rows = (parsed.filter(F.col('bar_start').isNotNull() &
                          F.col('source').isin('vnd_tradingview', 'dnse_tradingview', 'mas_tradingview'))
            .select('symbol', F.col('trade_date').cast('string').alias('day')).distinct().collect())
    return extend_observed(cfg, [(r.symbol, r.day) for r in rows])
