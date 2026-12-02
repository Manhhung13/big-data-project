"""Đo runtime HTTP/Elasticsearch sau khi Speed đã nhận dữ liệu trực tiếp."""
import argparse
import csv
from datetime import datetime, timezone, time
import json
import subprocess
from pathlib import Path
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo


def market_reference(now, rows, continuous_close=None):
    """Độ mới theo lịch pilot đã cấu hình; không đòi nến mới trong giờ nghỉ trưa."""
    local = now.astimezone(ZoneInfo('Asia/Ho_Chi_Minh'))
    completed, today_known = [], False
    for row in rows:
        if row['is_trading_day'].lower() != 'true':
            continue
        today_known |= row['trading_date'] == local.date().isoformat()
        start = datetime.fromisoformat(row['trading_date'] + 'T' + row['session_start']).replace(tzinfo=local.tzinfo)
        end = datetime.fromisoformat(row['trading_date'] + 'T' + row['session_end']).replace(tzinfo=local.tzinfo)
        if continuous_close and row.get('exchange') == 'HOSE' and start.hour >= 13:
            end = min(end, end.replace(hour=continuous_close.hour, minute=continuous_close.minute))
        if start <= local < end:
            return now, 'IN_CONFIGURED_SESSION'
        if end <= local:
            completed.append(end)
    if not today_known and local.weekday() < 5 and time(9) <= local.time() < time(14, 45):
        return None, 'TODAY_NOT_OBSERVED_IN_PILOT_CALENDAR'
    return (max(completed).astimezone(timezone.utc), 'OUTSIDE_CONFIGURED_SESSION') if completed else (None, 'NO_CALENDAR_REFERENCE')


def get(url, body=None):
    request = Request(url, data=json.dumps(body).encode() if body is not None else None,
                      headers={'Content-Type': 'application/json'})
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def runtime_services():
    root = Path(__file__).resolve().parents[1]
    command = ['docker', 'compose', '-f', 'docker-compose.yml', '-f', 'compose.integration.yaml',
               '--profile', 'live', '--profile', 'streaming', '--profile', 'dashboard',
               'ps', '--all', '--format', 'json']
    result = subprocess.run(command, cwd=root, check=True, capture_output=True, text=True, timeout=30)
    try:
        rows = json.loads(result.stdout)
        rows = rows if isinstance(rows, list) else [rows]
    except json.JSONDecodeError:
        rows = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    wanted = {'namenode', 'datanode', 'kafka', 'collector', 'news-collector', 'bronze-sink', 'speed', 'dashboard'}
    return {row['Service']: {'state': row['State'], 'health': row.get('Health', '')}
            for row in rows if row.get('Service') in wanted}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--es', default='http://127.0.0.1:9200')
    p.add_argument('--prefix', default='lambda-current-real-')
    p.add_argument('--out', type=Path, default=Path('artifacts/current/runtime-verification.json'))
    p.add_argument('--calendar', type=Path, default=Path('artifacts/current/reference/trading_calendar.csv'))
    p.add_argument('--continuous-close', type=time.fromisoformat, default=time(14, 30),
                   help='HOSE continuous-bar freshness cutoff; auction coverage is reported separately')
    a = p.parse_args()
    services = runtime_services()
    suffixes = ['stock-price-v1', 'stock-features-v1', 'stock-news-v1', 'news-density-v1', 'market-events-v1']
    indexes = {suffix: a.prefix + suffix for suffix in suffixes}
    counts = {key: get(a.es + '/' + name + '/_count')['count'] for key, name in indexes.items()}
    price = get(a.es + '/' + indexes['stock-price-v1'] + '/_search',
                {'size': 30, 'sort': [{'timestamp': 'desc'}, {'symbol': 'asc'}]})
    latest = [row['_source'] for row in price['hits']['hits']]
    news = get(a.es + '/' + indexes['stock-news-v1'] + '/_search',
               {'size': 0, 'aggs': {'sources': {'terms': {'field': 'source', 'size': 20}}}})
    sources = {row['key']: row['doc_count'] for row in news['aggregations']['sources']['buckets']}
    speed_counts = {key: get(a.es + '/' + name + '/_count', {'query': {'term': {'origin': 'speed'}}})['count']
                    for key, name in indexes.items()}
    with urlopen('http://127.0.0.1:8501/_stcore/health', timeout=15) as response:
        dashboard_health = response.read().decode().strip()
    observed = datetime.now(timezone.utc)
    timestamps = [datetime.fromisoformat(row['timestamp'].replace('Z', '+00:00')) for row in latest]
    age = (observed - max(timestamps)).total_seconds() if timestamps else None
    with a.calendar.open(encoding='utf-8-sig', newline='') as inp:
        calendar_rows = list(csv.DictReader(inp))
    configured_reference, _ = market_reference(observed, calendar_rows)
    reference, market_state = market_reference(observed, calendar_rows, a.continuous_close)
    market_delay = (reference - max(timestamps)).total_seconds() if reference and timestamps else None
    checks = dict(all_serving_views_nonempty=all(v > 0 for v in counts.values()),
                  all_eight_services_running=(len(services) == 8 and all(
                      row['state'] == 'running' and row['health'] in ('', 'healthy') for row in services.values())),
                  two_news_sources={'cafef', 'vnexpress'}.issubset(sources),
                  direct_stream_prices_present=speed_counts['stock-price-v1'] > 0,
                  direct_stream_density_updates_present=speed_counts['news-density-v1'] > 0,
                  dashboard_healthy=dashboard_health == 'ok',
                  latest_continuous_price_fresh=(market_delay is not None and market_delay < 300
                                                and age is not None and age >= -60))
    report = dict(status='PASS' if all(checks.values()) else 'FAIL', checked_at=observed.isoformat(),
                  checks=checks, index_prefix=a.prefix, counts=counts, speed_counts=speed_counts,
                  services=services,
                  news_sources=sources, newest_price_age_seconds=age,
                  market_state=market_state, freshness_reference=reference.isoformat() if reference else None,
                  market_relative_delay_seconds=market_delay,
                  configured_session_reference=configured_reference.isoformat() if configured_reference else None,
                  configured_session_gap_seconds=((configured_reference - max(timestamps)).total_seconds()
                                                  if configured_reference and timestamps else None),
                  price_coverage={'continuous_close': a.continuous_close.isoformat(),
                                  'auction': 'NOT_SUPPORTED: terminal 14:45 bar remains raw/quarantined',
                                  'schedule_source': 'https://staticfile.hsx.vn/Uploads/UploadDocuments/2453338/HTGD_Quy%20dinh%20can%20biet%20khi%20GDCK%20tren%20HOSE_T2.2026.pdf'},
                  latest_prices=[{key: row.get(key) for key in ('symbol', 'timestamp', 'processed_at', 'origin', 'close')}
                                 for row in latest],
                  latency_note='Freshness covers continuous bars only. Wall-clock age and full pilot-session gap remain reported; auction and official holiday-calendar coverage are not claimed.')
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps({k: v for k, v in report.items() if k != 'latest_prices'}, ensure_ascii=False, indent=2))
    if not all(checks.values()):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
