import csv
from pathlib import Path
import pytest
from stock_pipeline.reference import extend_observed


def test_only_observed_known_symbols_extend_calendar(tmp_path, monkeypatch):
    import stock_pipeline.reference as reference
    monkeypatch.setattr(reference, 'repository_root', lambda: tmp_path)
    folder = tmp_path / 'artifacts/current/reference'
    folder.mkdir(parents=True)
    symbol = folder / 'symbol_master.csv'
    calendar = folder / 'trading_calendar.csv'
    symbol.write_text('symbol,exchange,company_name,aliases,effective_from,effective_to\n'
                      'FPT,HOSE,FPT,FPT,2026-01-01,2026-11-26\n', encoding='utf-8')
    calendar.write_text('exchange,trading_date,session_id,session_start,session_end,is_trading_day,calendar_version\n', encoding='utf-8')
    cfg = {'market': {'symbol_file': str(symbol), 'calendar_file': str(calendar)}}
    report = extend_observed(cfg, [('FPT', '2026-12-02'), ('FAKE', '2026-12-03')])
    assert report['added_dates'] == ['2026-12-02']
    with calendar.open(encoding='utf-8') as inp:
        rows = list(csv.DictReader(inp))
    assert len(rows) == 2
    assert {r['trading_date'] for r in rows} == {'2026-12-02'}
    extend_observed(cfg, [('FPT', '2026-12-02')])
    with calendar.open(encoding='utf-8') as inp:
        assert len(list(csv.DictReader(inp))) == 2


def test_source_reference_cannot_be_modified(tmp_path, monkeypatch):
    import stock_pipeline.reference as reference
    monkeypatch.setattr(reference, 'repository_root', lambda: tmp_path)
    cfg = {'market': {'symbol_file': 'reference/symbol_master.csv',
                      'calendar_file': 'reference/trading_calendar.csv'}}
    with pytest.raises(ValueError, match='artifacts'):
        extend_observed(cfg, [('FPT', '2026-12-02')])
